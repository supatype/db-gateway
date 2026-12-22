package kafka

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/supatype/db-gateway/internal/routing"
	"github.com/supatype/db-gateway/metrics"
	"github.com/supatype/db-gateway/session"

	"github.com/rs/zerolog/log"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// DefaultMaxFrameBytes matches pg_topics' own post-login limit with its
// defaults: max_message_bytes (1 MiB) plus 64 KiB of slack.
const DefaultMaxFrameBytes = 1024*1024 + 64*1024

// preAuthFrameBytes matches pg_topics' PREAUTH_FRAME_MAX: nothing a client
// sends before login needs more.
const preAuthFrameBytes = 64 * 1024

// DefaultAuthTimeout matches pg_topics' AUTH_TIMEOUT: a client that has not
// logged in by then is closed.
const DefaultAuthTimeout = 10 * time.Second

// DialFunc dials a project's listener. Tests substitute their own.
type DialFunc func(ctx context.Context, network, address string) (net.Conn, error)

// CertificateSource supplies the gateway's own certificate for each handshake.
type CertificateSource interface {
	GetCertificate() (*tls.Certificate, error)
}

// Config configures the Kafka initiator.
type Config struct {
	Router routing.Router
	Dial   DialFunc
	Certs  CertificateSource
	// BackendTLS is the client side of the hop to pg_topics, which only
	// speaks TLS. Nil uses backendTLSConfig.
	BackendTLS    *tls.Config
	MaxFrameBytes int
	AuthTimeout   time.Duration
	Metrics       *metrics.GatewayMetrics
}

// Initiator terminates TLS for a Kafka client, routes its login and returns
// a session that forwards the rest of the connection.
type Initiator struct {
	cfg Config
}

// NewInitiator fills defaults and checks the required fields.
func NewInitiator(cfg Config) (*Initiator, error) {
	if cfg.Router == nil || cfg.Certs == nil {
		return nil, errors.New("kafka initiator needs a router and a certificate source")
	}
	if cfg.Dial == nil {
		var d net.Dialer
		cfg.Dial = d.DialContext
	}
	if cfg.BackendTLS == nil {
		cfg.BackendTLS = backendTLSConfig()
	}
	if cfg.MaxFrameBytes <= 0 {
		cfg.MaxFrameBytes = DefaultMaxFrameBytes
	}
	if cfg.AuthTimeout <= 0 {
		cfg.AuthTimeout = DefaultAuthTimeout
	}
	return &Initiator{cfg: cfg}, nil
}

// backendTLSConfig encrypts the in-cluster hop to pg_topics without checking
// its certificate. pg_topics serves the project's CloudNativePG server
// certificate, signed by a CA that exists only in the project's namespace,
// so the gateway has nothing to check it against. The hop is the same one
// the Postgres listeners already use in plain text: pod to pod over the
// cluster's WireGuard mesh, to a Service name only the cluster can answer.
// The client's password crosses it either way, as it does for Postgres.
func backendTLSConfig() *tls.Config {
	return &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: true, //nolint:gosec // see the comment above
	}
}

// InitSession implements the gateway's sessionInitiator for the Kafka
// listener.
func (i *Initiator) InitSession(ctx context.Context, _ string, _ routing.Endpoint, conn net.Conn) (session.Session, error) {
	if err := conn.SetDeadline(time.Now().Add(i.cfg.AuthTimeout)); err != nil {
		return nil, err
	}
	tlsConn := tls.Server(conn, &tls.Config{
		MinVersion: tls.VersionTLS12,
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			return i.cfg.Certs.GetCertificate()
		},
	})
	if err := tlsConn.HandshakeContext(ctx); err != nil {
		return nil, fmt.Errorf("kafka TLS handshake: %w", err)
	}
	backend, route, err := i.login(ctx, tlsConn)
	if err != nil {
		return nil, err
	}
	if err := tlsConn.SetDeadline(time.Time{}); err != nil {
		_ = backend.Close()
		return nil, err
	}
	return &proxySession{
		tenantID: route.TenantID,
		client:   tlsConn,
		backend:  backend,
		maxFrame: i.cfg.MaxFrameBytes,
		metrics:  i.cfg.Metrics,
	}, nil
}

// login answers the client until it sends SaslAuthenticate, then logs in to
// the routed project and returns the open backend connection.
func (i *Initiator) login(ctx context.Context, client net.Conn) (net.Conn, routing.Route, error) {
	handshook := false
	for {
		frame, err := readFrame(client, preAuthFrameBytes)
		if err != nil {
			return nil, routing.Route{}, err
		}
		req, err := parseRequest(frame)
		if err != nil {
			return nil, routing.Route{}, err
		}
		if req.key != keyApiVersions && !offered(req.key, req.version) {
			return nil, routing.Route{}, protocolError("API key %d v%d is not offered", req.key, req.version)
		}
		switch {
		case req.key == keyApiVersions:
			err = writeAll(client, apiVersionsAnswer(req))
		case req.key == keySaslHandshake && !handshook:
			handshook, err = answerHandshake(client, req)
		case req.key == keySaslAuthenticate && handshook:
			return i.authenticate(ctx, client, req)
		default:
			return nil, routing.Route{}, protocolError("API key %d came before authentication", req.key)
		}
		if err != nil {
			return nil, routing.Route{}, err
		}
	}
}

// apiVersionsAnswer answers in the asked version, or in v0 with
// UNSUPPORTED_VERSION when the client asked for more than v3, which tells it
// what to retry with (KIP-511).
func apiVersionsAnswer(req request) []byte {
	resp := kmsg.NewPtrApiVersionsResponse()
	resp.ApiKeys = apiVersions
	if offered(req.key, req.version) {
		resp.SetVersion(req.version)
	} else {
		resp.SetVersion(0)
		resp.ErrorCode = errUnsupportedVersion
	}
	return encodeResponse(resp, req.correlationID)
}

// answerHandshake accepts PLAIN and refuses any other mechanism.
func answerHandshake(client net.Conn, req request) (bool, error) {
	body := kmsg.NewPtrSASLHandshakeRequest()
	body.SetVersion(req.version)
	if err := body.ReadFrom(req.body); err != nil {
		return false, protocolError("SaslHandshake: %v", err)
	}
	resp := kmsg.NewPtrSASLHandshakeResponse()
	resp.SetVersion(req.version)
	resp.SupportedMechanisms = []string{mechanismPlain}
	if body.Mechanism != mechanismPlain {
		resp.ErrorCode = errUnsupportedSaslMechanism
		_ = writeAll(client, encodeResponse(resp, req.correlationID))
		return false, refusal("SASL mechanism %q is not offered", body.Mechanism)
	}
	return true, writeAll(client, encodeResponse(resp, req.correlationID))
}

// authenticate routes the PLAIN login and logs in to the project with the
// tenant suffix taken off the user name. The project's answer goes back to
// the client unchanged.
func (i *Initiator) authenticate(ctx context.Context, client net.Conn, req request) (net.Conn, routing.Route, error) {
	body := kmsg.NewPtrSASLAuthenticateRequest()
	body.SetVersion(req.version)
	if err := body.ReadFrom(req.body); err != nil {
		return nil, routing.Route{}, protocolError("SaslAuthenticate: %v", err)
	}
	login, err := parsePlain(body.SASLAuthBytes)
	if err != nil {
		return nil, routing.Route{}, refuseLogin(client, req, err.Error())
	}
	route, err := i.cfg.Router.Resolve(ctx, routing.EndpointKafka, login.user, "")
	if err != nil {
		return nil, routing.Route{}, refuseLogin(client, req, err.Error())
	}
	backend, answer, err := i.loginToProject(ctx, route, req, login.password)
	if err != nil {
		log.Ctx(ctx).Warn().Err(err).Str("tenant_id", route.TenantID).Msg("kafka backend unavailable")
		return nil, route, refuseLogin(client, req, "the project's Kafka listener is unavailable")
	}
	err = writeAll(client, answer.frame)
	if err == nil && answer.errorCode != 0 {
		err = refusal("the project refused the login with error %d", answer.errorCode)
	}
	if err != nil {
		_ = backend.Close()
		return nil, route, err
	}
	return backend, route, nil
}

// loginToProject dials the routed listener and logs in there as the
// tenant's role. The connection it returns has no deadline left on it.
func (i *Initiator) loginToProject(ctx context.Context, route routing.Route, req request, password string) (net.Conn, backendAnswer, error) {
	backend, err := i.dialBackend(ctx, route)
	if err != nil {
		return nil, backendAnswer{}, err
	}
	answer, err := backendLogin(backend, req, plainLogin{user: route.Role, password: password})
	if err == nil {
		err = backend.SetDeadline(time.Time{})
	}
	if err != nil {
		_ = backend.Close()
		return nil, backendAnswer{}, err
	}
	return backend, answer, nil
}

func (i *Initiator) dialBackend(ctx context.Context, route routing.Route) (net.Conn, error) {
	raw, err := i.cfg.Dial(ctx, "tcp", route.Address)
	if err != nil {
		return nil, err
	}
	if err := raw.SetDeadline(time.Now().Add(i.cfg.AuthTimeout)); err != nil {
		_ = raw.Close()
		return nil, err
	}
	conn := tls.Client(raw, i.cfg.BackendTLS)
	if err := conn.HandshakeContext(ctx); err != nil {
		_ = raw.Close()
		return nil, fmt.Errorf("backend TLS handshake: %w", err)
	}
	return conn, nil
}

// refuseLogin answers SaslAuthenticate with SASL_AUTHENTICATION_FAILED and a
// message that names no backend, then returns the refusal for the log.
func refuseLogin(client net.Conn, req request, reason string) error {
	resp := kmsg.NewPtrSASLAuthenticateResponse()
	resp.SetVersion(req.version)
	resp.ErrorCode = errSaslAuthenticationFailed
	message := "authentication failed: " + reason
	resp.ErrorMessage = &message
	_ = writeAll(client, encodeResponse(resp, req.correlationID))
	return refusal("%s", reason)
}

// refusal is a login the gateway or the project turned down. It is the
// client's doing, so the server logs it at debug level like a refused
// Postgres login.
func refusal(format string, args ...any) error {
	return &routing.ClientError{Code: "kafka", Message: fmt.Sprintf(format, args...)}
}

func writeAll(conn net.Conn, b []byte) error {
	_, err := conn.Write(b)
	return err
}
