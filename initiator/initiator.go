package initiator

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"strings"

	"github.com/supatype/db-gateway/internal/o11y"
	"github.com/supatype/db-gateway/internal/routing"
	"github.com/supatype/db-gateway/session"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/rs/zerolog/log"
	"go.opentelemetry.io/otel/trace"
)

type Initiator interface {
	InitSession(ctx context.Context, sessionID string, endpoint routing.Endpoint, conn net.Conn) (session.Session, error)
}

type SessionHandler interface {
	CreateBackendSession(ctx context.Context, endpoint routing.Endpoint, inboundConn net.Conn, startupMessage *pgproto3.StartupMessage) (session.Session, error)
	CancelSession(ctx context.Context, req *pgproto3.CancelRequest, inboundConn net.Conn) error
}

// CertificateSource supplies the server certificate for each TLS handshake, so
// a rotated Kubernetes TLS secret can be picked up without a restart.
type CertificateSource interface {
	GetCertificate() (*tls.Certificate, error)
}

type staticCertificate struct {
	cert *tls.Certificate
}

func (s staticCertificate) GetCertificate() (*tls.Certificate, error) { return s.cert, nil }

// TLSInitiator speaks the PostgreSQL startup handshake, terminating TLS and
// handing backend sessions to the proxy. It accepts classic SSLRequest and
// direct TLS, plaintext CancelRequest (psql sends these without TLS), and
// rejects unencrypted startup messages.
type TLSInitiator struct {
	certSource CertificateSource
	handler    SessionHandler
	tracer     trace.Tracer
}

func New(tracer trace.Tracer, handler SessionHandler, certificate *tls.Certificate) (*TLSInitiator, error) {
	if certificate == nil {
		return nil, errors.New("TLS certificate is required")
	}
	return NewWithSource(tracer, handler, staticCertificate{cert: certificate})
}

// NewWithSource is New with a certificate source that may reload the
// certificate from disk on renewal.
func NewWithSource(tracer trace.Tracer, handler SessionHandler, source CertificateSource) (*TLSInitiator, error) {
	if source == nil {
		return nil, errors.New("TLS certificate source is required")
	}
	return &TLSInitiator{
		certSource: source,
		handler:    handler,
		tracer:     tracer,
	}, nil
}

// bufferedConn presents the bufio.Reader (which also carried the PROXY header
// parse) as a net.Conn so pgproto3 and crypto/tls can read from it.
type bufferedConn struct {
	net.Conn
	reader *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) { return c.reader.Read(p) }

func (si *TLSInitiator) InitSession(ctx context.Context, _ string, endpoint routing.Endpoint, conn net.Conn) (sess session.Session, err error) {
	ctx, span := si.tracer.Start(ctx, "init_session")
	defer o11y.CloseSpan(span, &err)

	reader := bufio.NewReader(conn)
	buffered := &bufferedConn{Conn: conn, reader: reader}

	// Peek through the buffered connection so a PROXY protocol header is
	// consumed before the first application byte is inspected.
	first, err := reader.Peek(1)
	if err != nil {
		return nil, fmt.Errorf("peek connection: %w", err)
	}
	if first[0] == 0x16 {
		tlsConn, err := si.handshake(ctx, buffered)
		if err != nil {
			return nil, err
		}
		return si.afterTLS(ctx, endpoint, tlsConn)
	}
	return si.beforeTLS(ctx, endpoint, buffered)
}

func (si *TLSInitiator) beforeTLS(ctx context.Context, endpoint routing.Endpoint, conn net.Conn) (session.Session, error) {
	inbound := pgproto3.NewBackend(conn, conn)
	for {
		msg, err := si.receiveStartupMessage(inbound)
		if err != nil {
			return nil, err
		}
		switch m := msg.(type) {
		case *pgproto3.CancelRequest:
			log.Ctx(ctx).Debug().Msg("plaintext CancelRequest received")
			if err := si.handler.CancelSession(ctx, m, conn); err != nil && !errors.Is(err, session.ErrCancelNotFound) {
				log.Ctx(ctx).Warn().Err(err).Msg("cancel session")
			}
			return session.NoopSession(), nil
		case *pgproto3.GSSEncRequest:
			inbound.Send(&NoResponse{})
			if err := inbound.Flush(); err != nil {
				return nil, err
			}
			continue
		case *pgproto3.SSLRequest:
			inbound.Send(&SSLYesResponse{})
			if err := inbound.Flush(); err != nil {
				return nil, err
			}
			tlsConn, err := si.handshake(ctx, conn)
			if err != nil {
				return nil, err
			}
			return si.afterTLS(ctx, endpoint, tlsConn)
		case *pgproto3.StartupMessage:
			inbound.Send(&pgproto3.ErrorResponse{Severity: "FATAL", Code: "28000", Message: ErrorSSLRequired.Error()})
			_ = inbound.Flush()
			return nil, ErrorSSLRequired
		case *pgproto3.Terminate:
			return session.NoopSession(), nil
		default:
			return nil, fmt.Errorf("unexpected startup message %T", msg)
		}
	}
}

func (si *TLSInitiator) afterTLS(ctx context.Context, endpoint routing.Endpoint, conn net.Conn) (session.Session, error) {
	inbound := pgproto3.NewBackend(conn, conn)
	for {
		msg, err := si.receiveStartupMessage(inbound)
		if err != nil {
			return nil, err
		}
		switch m := msg.(type) {
		case *pgproto3.SSLRequest, *pgproto3.GSSEncRequest:
			continue
		case *pgproto3.CancelRequest:
			log.Ctx(ctx).Debug().Msg("CancelRequest received")
			if err := si.handler.CancelSession(ctx, m, conn); err != nil && !errors.Is(err, session.ErrCancelNotFound) {
				log.Ctx(ctx).Warn().Err(err).Msg("cancel session")
			}
			return session.NoopSession(), nil
		case *pgproto3.StartupMessage:
			log.Ctx(ctx).Debug().Msg("StartupMessage received")
			sess, err := si.handler.CreateBackendSession(ctx, endpoint, conn, m)
			if err != nil {
				si.sendClientError(ctx, inbound, err)
				return nil, err
			}
			return sess, nil
		case *pgproto3.Terminate:
			return session.NoopSession(), nil
		default:
			si.sendClientError(ctx, inbound, &routing.ClientError{Code: "08P01", Message: "unsupported startup message"})
			return nil, fmt.Errorf("unexpected startup message %T", msg)
		}
	}
}

func (si *TLSInitiator) sendClientError(ctx context.Context, inbound *pgproto3.Backend, err error) {
	response := &pgproto3.ErrorResponse{
		Severity: "FATAL",
		Code:     "08006",
		Message:  "unable to connect to database",
	}
	var clientErr *routing.ClientError
	if errors.As(err, &clientErr) {
		response.Code = clientErr.Code
		response.Message = clientErr.Message
	} else {
		log.Ctx(ctx).Error().Err(err).Msg("backend session failed")
	}
	inbound.Send(response)
	_ = inbound.Flush()
}

func (si *TLSInitiator) receiveStartupMessage(inbound *pgproto3.Backend) (pgproto3.FrontendMessage, error) {
	message, err := inbound.ReceiveStartupMessage()
	if err != nil {
		if strings.Contains(err.Error(), "unknown startup message code") {
			return message, ErrorStartupMsgCode
		}
		if strings.Contains(err.Error(), "invalid length of startup packet") {
			return message, ErrorStartupMsgLength
		}
		return message, fmt.Errorf("receive startup message: %w", err)
	}
	return message, nil
}

func (si *TLSInitiator) handshake(ctx context.Context, conn net.Conn) (*tls.Conn, error) {
	certificate, err := si.certSource.GetCertificate()
	if err != nil {
		return nil, fmt.Errorf("load TLS certificate: %w", err)
	}
	config := tls.Config{
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			return si.certSource.GetCertificate()
		},
		Certificates: []tls.Certificate{*certificate},
		MinVersion:   tls.VersionTLS12,
	}
	tlsConn := tls.Server(conn, &config)
	if err := tlsConn.HandshakeContext(ctx); err != nil {
		return nil, fmt.Errorf("TLS handshake failed: %w", err)
	}
	return tlsConn, nil
}
