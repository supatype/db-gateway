package session

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/supatype/db-gateway/internal/o11y"
	"github.com/supatype/db-gateway/internal/routing"
	"github.com/supatype/db-gateway/metrics"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/rs/zerolog/log"
	"go.opentelemetry.io/otel/trace"
)

// DialFunc dials a backend address. Tests substitute a net.Pipe dialer.
type DialFunc func(ctx context.Context, network, address string) (net.Conn, error)

// ProxyConfig configures the backend session proxy.
type ProxyConfig struct {
	Tracer      trace.Tracer
	Router      routing.Router
	Dial        DialFunc
	CancelStore CancelStore
	CancelTTL   time.Duration
	Metrics     *metrics.GatewayMetrics
}

// Proxy creates backend sessions and routes cancel requests.
type Proxy struct {
	tracer      trace.Tracer
	router      routing.Router
	dial        DialFunc
	cancelStore CancelStore
	cancelTTL   time.Duration
	metrics     *metrics.GatewayMetrics
}

func NewProxy(cfg ProxyConfig) *Proxy {
	if cfg.Dial == nil {
		cfg.Dial = func(ctx context.Context, network, address string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, network, address)
		}
	}
	if cfg.CancelTTL <= 0 {
		cfg.CancelTTL = 24 * time.Hour
	}
	return &Proxy{
		tracer:      cfg.Tracer,
		router:      cfg.Router,
		dial:        cfg.Dial,
		cancelStore: cfg.CancelStore,
		cancelTTL:   cfg.CancelTTL,
		metrics:     cfg.Metrics,
	}
}

func invalidStartup(message string) error {
	return &routing.ClientError{Code: "0A000", Message: message}
}

// validateStartupParameters rejects startup parameters the gateway does not
// support. In particular replication bypasses PgBouncer pooling and options
// can change per-session settings outside the role defaults.
func validateStartupParameters(params map[string]string) error {
	for key, value := range params {
		switch strings.ToLower(key) {
		case "replication":
			if value != "" && value != "false" && value != "0" {
				return invalidStartup("logical replication is not supported through the gateway")
			}
		case "options":
			if strings.TrimSpace(value) != "" {
				return invalidStartup("startup options are not supported through the gateway; use role defaults")
			}
		}
	}
	return nil
}

func rewriteStartup(startup *pgproto3.StartupMessage, route routing.Route) *pgproto3.StartupMessage {
	params := make(map[string]string, len(startup.Parameters))
	for key, value := range startup.Parameters {
		params[key] = value
	}
	params["user"] = route.Role
	params["database"] = route.Database
	return &pgproto3.StartupMessage{ProtocolVersion: startup.ProtocolVersion, Parameters: params}
}

// CreateBackendSession validates the startup login, dials the routed backend
// and sends it a startup message with the tenant suffix stripped.
func (p *Proxy) CreateBackendSession(
	ctx context.Context,
	endpoint routing.Endpoint,
	inboundConn net.Conn,
	startupMessage *pgproto3.StartupMessage,
) (sess Session, err error) {
	ctx, span := p.tracer.Start(ctx, "create_backend_session")
	defer o11y.CloseSpan(span, &err)

	if err := validateStartupParameters(startupMessage.Parameters); err != nil {
		return nil, err
	}
	user := startupMessage.Parameters["user"]
	database := startupMessage.Parameters["database"]
	route, err := p.router.Resolve(ctx, endpoint, user, database)
	if err != nil {
		return nil, err
	}

	outConn, err := p.dial(ctx, "tcp", route.Address)
	if err != nil {
		log.Ctx(ctx).Warn().Err(err).Str("tenant_id", route.TenantID).Str("endpoint", string(endpoint)).Msg("backend dial failed")
		return nil, &routing.ClientError{Code: "08006", Message: "database is unavailable"}
	}
	if err := sendMessage(outConn, rewriteStartup(startupMessage, route)); err != nil {
		_ = outConn.Close()
		return nil, fmt.Errorf("send startup message: %w", err)
	}

	onBackendKey := func(pid, secret uint32) {
		if p.cancelStore == nil {
			return
		}
		putCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		key := BackendKey{PID: pid, Secret: secret}
		if err := p.cancelStore.Put(putCtx, key, CancelTarget{Address: route.Address}, p.cancelTTL); err != nil {
			log.Warn().Err(err).Str("tenant_id", route.TenantID).Msg("store cancel key failed")
		}
	}
	return New(p.tracer, route.TenantID, inboundConn, outConn, p.metrics, onBackendKey), nil
}

// CancelSession forwards a CancelRequest to the backend that issued the key.
// It sends no response: PostgreSQL closes the cancel connection silently.
func (p *Proxy) CancelSession(ctx context.Context, req *pgproto3.CancelRequest, _ net.Conn) (err error) {
	ctx, span := p.tracer.Start(ctx, "cancel_session")
	defer o11y.CloseSpan(span, &err)

	if p.cancelStore == nil {
		return ErrCancelNotFound
	}
	if len(req.SecretKey) != 4 {
		return ErrCancelNotFound
	}
	key := BackendKey{PID: req.ProcessID, Secret: binary.BigEndian.Uint32(req.SecretKey)}
	target, ok, err := p.cancelStore.Get(ctx, key)
	if err != nil {
		return fmt.Errorf("look up cancel key: %w", err)
	}
	if !ok {
		return ErrCancelNotFound
	}
	outConn, err := p.dial(ctx, "tcp", target.Address)
	if err != nil {
		return fmt.Errorf("dial backend for cancel: %w", err)
	}
	defer outConn.Close()
	if err := sendMessage(outConn, req); err != nil {
		return err
	}
	log.Ctx(ctx).Debug().Str("backend", target.Address).Uint32("pid", key.PID).Msg("forwarded cancel request")
	return nil
}

// IsCancelNotFound reports whether err is an unknown cancel key.
func IsCancelNotFound(err error) bool { return errors.Is(err, ErrCancelNotFound) }

func sendMessage(conn net.Conn, msg pgproto3.FrontendMessage) error {
	var buffer [256]byte
	bytes, err := msg.Encode(buffer[:0])
	if err != nil {
		return fmt.Errorf("encode message [%T]: %w", msg, err)
	}
	if _, err = conn.Write(bytes); err != nil {
		return fmt.Errorf("send message [%T]: %w", msg, err)
	}
	return nil
}
