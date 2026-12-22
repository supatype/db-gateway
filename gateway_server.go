package gateway

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime/debug"
	"time"

	"github.com/supatype/db-gateway/initiator"
	"github.com/supatype/db-gateway/internal/routing"
	"github.com/supatype/db-gateway/metrics"
	"github.com/supatype/db-gateway/session"

	"github.com/elastic/go-concert/ctxtool"
	"github.com/google/uuid"
	proxyproto "github.com/pires/go-proxyproto"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

type Server interface {
	Run(context.Context) error
}

type server struct {
	initiator            sessionInitiator
	drainer              *timedWaitGroup
	listeners            []listenerConfig
	metrics              *metrics.GatewayMetrics
	shutdownSignal       context.Context
	clientTCPUserTimeout time.Duration
	maxConnections       int64
}

type sessionInitiator interface {
	InitSession(ctx context.Context, sessionID string, endpoint routing.Endpoint, conn net.Conn) (session.Session, error)
}

type listenerConfig struct {
	address  string
	endpoint routing.Endpoint
	policy   proxyproto.Policy
}

const sessionIDKey = "session_id"

// ServerConfig holds the two public Postgres listeners and drain settings.
// Session goes to Postgres directly, transaction to the CNPG PgBouncer Pooler.
type ServerConfig struct {
	SessionListen        string
	TransactionListen    string
	KafkaListen          string
	RequireProxyHeader   bool
	DrainingTime         time.Duration
	ShutdownSignal       context.Context
	ClientTCPUserTimeout time.Duration
	MaxConnections       int64
}

func NewServer(si sessionInitiator, cfg ServerConfig, m *metrics.GatewayMetrics) Server {
	if si == nil {
		si = initiator.NewRejectInitiator()
	}
	policy := proxyproto.IGNORE
	if cfg.RequireProxyHeader {
		policy = proxyproto.REQUIRE
	}
	var listeners []listenerConfig
	if cfg.SessionListen != "" {
		listeners = append(listeners, listenerConfig{
			address:  cfg.SessionListen,
			endpoint: routing.EndpointSession,
			policy:   policy,
		})
	}
	if cfg.TransactionListen != "" {
		listeners = append(listeners, listenerConfig{
			address:  cfg.TransactionListen,
			endpoint: routing.EndpointTransaction,
			policy:   policy,
		})
	}
	if cfg.KafkaListen != "" {
		listeners = append(listeners, listenerConfig{
			address:  cfg.KafkaListen,
			endpoint: routing.EndpointKafka,
			policy:   policy,
		})
	}
	return &server{
		listeners:            listeners,
		drainer:              newTimedWaitGroup(cfg.DrainingTime),
		initiator:            si,
		metrics:              m,
		shutdownSignal:       cfg.ShutdownSignal,
		clientTCPUserTimeout: cfg.ClientTCPUserTimeout,
		maxConnections:       cfg.MaxConnections,
	}
}

func (s *server) Run(ctx context.Context) error {
	if len(s.listeners) == 0 {
		return errors.New("no Postgres listener configured")
	}
	ctx = log.Logger.WithContext(ctx)
	listeners, err := s.listen(ctx)
	if err != nil {
		return err
	}
	return s.runWithListeners(ctx, listeners)
}

func (s *server) listen(ctx context.Context) ([]net.Listener, error) {
	lc := newListenConfig()
	listeners := make([]net.Listener, 0, len(s.listeners))
	for _, cfg := range s.listeners {
		baseListener, err := lc.Listen(ctx, "tcp", cfg.address)
		if err != nil {
			for _, l := range listeners {
				_ = l.Close()
			}
			return nil, err
		}
		wrapped := newProxyListener(baseListener, cfg.policy)
		listeners = append(listeners, &endpointListener{Listener: wrapped, endpoint: cfg.endpoint})
	}
	return listeners, nil
}

// endpointListener carries the endpoint mode alongside a bound listener.
type endpointListener struct {
	net.Listener
	endpoint routing.Endpoint
}

func newListenConfig() net.ListenConfig {
	var lc net.ListenConfig
	lc.SetMultipathTCP(false)
	return lc
}

// newProxyListener wraps a listener with PROXY protocol version 1 and 2
// support. REQUIRE fails any connection that arrives without a PROXY header;
// IGNORE reads and drops a header and uses the socket address.
func newProxyListener(l net.Listener, policy proxyproto.Policy) *proxyproto.Listener {
	trusted := policy == proxyproto.REQUIRE || policy == proxyproto.USE
	log.Info().Msgf("listening on %s, trusting the PROXY protocol header: %t", l.Addr(), trusted)
	return &proxyproto.Listener{
		Listener: l,
		ConnPolicy: func(_ proxyproto.ConnPolicyOptions) (proxyproto.Policy, error) {
			return policy, nil
		},
	}
}

func endpointOf(l net.Listener) routing.Endpoint {
	if el, ok := l.(*endpointListener); ok {
		return el.endpoint
	}
	return routing.EndpointSession
}

func (s *server) runWithListeners(ctx context.Context, listeners []net.Listener) error {
	var ac ctxtool.AutoCancel
	defer ac.Cancel()

	drainDone := make(chan struct{})
	serveCtx := ac.With(ctxtool.WithFunc(ctx, func() {
		defer close(drainDone)
		for _, l := range listeners {
			_ = l.Close()
		}
		if !s.shuttingDown(ctx) {
			return
		}
		log.Info().Msgf("draining %d active connections, waiting up to %s", s.drainer.GetCount(), s.drainer.drainingTimeout)
		if err := s.drainer.Wait(context.Background()); err != nil {
			log.Info().Msgf("draining period completed, closing %v active connections after draining period", s.drainer.GetCount())
		} else {
			log.Info().Msg("no active connections left")
		}
	}))

	serveErrs := make(chan error, len(listeners))
	for _, l := range listeners {
		listener := l
		go func() { serveErrs <- s.serve(serveCtx, listener) }()
	}

	err := <-serveErrs
	if !s.shuttingDown(ctx) {
		return err
	}
	<-drainDone
	return nil
}

func (s *server) shuttingDown(ctx context.Context) bool {
	if s.shutdownSignal != nil {
		return s.shutdownSignal.Err() != nil
	}
	return ctx.Err() != nil
}

func (s *server) serve(ctx context.Context, l net.Listener) error {
	logger := log.Ctx(ctx)
	endpoint := endpointOf(l)

	for ctx.Err() == nil {
		conn, err := l.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		if s.maxConnections > 0 && s.drainer.GetCount() >= s.maxConnections {
			_ = conn.Close()
			logger.Warn().Int64("max_connections", s.maxConnections).Msg("connection rejected: gateway connection cap reached")
			continue
		}

		if s.clientTCPUserTimeout > 0 {
			if err := session.SetConnTCPUserTimeout(rawClientConn(conn), s.clientTCPUserTimeout); err != nil {
				logger.Warn().Err(err).Msg("set client TCP_USER_TIMEOUT")
			}
		}

		go func() {
			defer func() {
				if r := recover(); r != nil {
					event := logger.Error().Bytes("error.stack", debug.Stack())
					if err, ok := r.(error); ok {
						event = event.Err(err)
					} else {
						event = event.Err(fmt.Errorf("%v", r))
					}
					event.Msg("session panic")
				}
			}()

			defer conn.Close()

			startTime := time.Now()
			s.metrics.ConnectionStart(ctx, metrics.ProtocolWire)
			var branchID string
			defer func() {
				s.metrics.ConnectionEnd(ctx, metrics.ProtocolWire, time.Since(startTime))
			}()

			sessionID := uuid.New().String()
			sessionLogger := logger.With().Str(sessionIDKey, sessionID).Str("listener", string(endpoint)).Logger()

			sessionLogger.Debug().Msg("new client session")
			defer func() { sessionLogger.Debug().Msg("client session ended") }()

			var err error
			branchID, err = s.startSession(sessionLogger.WithContext(ctx), sessionID, conn, endpoint)

			sessionLogger = enrichSessionLogger(sessionLogger, conn, branchID)
			if err != nil {
				if isIgnorableError(err) {
					sessionLogger.Debug().Err(err).Msg("ignorable error during gw session")
				} else {
					sessionLogger.Error().Err(err).Msg("error during gw session")
				}
			}
		}()
	}

	return ctx.Err()
}

func rawClientConn(conn net.Conn) net.Conn {
	if proxyConn, ok := conn.(*proxyproto.Conn); ok {
		return proxyConn.Raw()
	}
	return conn
}

func isProxyProtocolConn(conn net.Conn) bool {
	proxyConn, ok := conn.(*proxyproto.Conn)
	if !ok {
		return false
	}
	return proxyConn.ProxyHeader() != nil
}

func enrichSessionLogger(logger zerolog.Logger, conn net.Conn, branchID string) zerolog.Logger {
	logger = logger.With().Str("tenant_id", branchID).Logger()
	return enrichConnectionLogger(logger, conn)
}

func enrichConnectionLogger(logger zerolog.Logger, conn net.Conn) zerolog.Logger {
	context := logger.With().Bool("external_connection", isProxyProtocolConn(conn))
	if addr := conn.RemoteAddr(); addr != nil {
		context = context.Str("client_addr", addr.String())
	}
	if addr := conn.LocalAddr(); addr != nil {
		context = context.Str("destination_addr", addr.String())
	}
	if proxyConn, ok := conn.(*proxyproto.Conn); ok {
		if rawAddr := proxyConn.Raw().LocalAddr(); rawAddr != nil {
			context = context.Str("gateway_addr", rawAddr.String())
		}
		if header := proxyConn.ProxyHeader(); header != nil {
			context = context.Int("proxy_protocol_version", int(header.Version))
		}
	}
	return context.Logger()
}

func isIgnorableError(err error) bool {
	if errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, initiator.ErrorSSLRequired) ||
		errors.Is(err, initiator.ErrorStartupMsgCode) ||
		errors.Is(err, initiator.ErrorStartupMsgLength) ||
		errors.Is(err, session.ErrCancelNotFound) {
		return true
	}
	var clientErr *routing.ClientError
	return errors.As(err, &clientErr)
}

func branchIDFromError(err error) string {
	type branchIDError interface {
		error
		BranchID() string
	}
	var branchErr branchIDError
	if errors.As(err, &branchErr) {
		return branchErr.BranchID()
	}
	return ""
}

func (s *server) startSession(ctx context.Context, sessionID string, clientConn net.Conn, endpoint routing.Endpoint) (string, error) {
	if err := s.drainer.Add(1); err != nil {
		_ = clientConn.Close()
		log.Info().Msg("connection attempt rejected while in draining mode")
		return "", nil
	}

	ctx, cancel := ctxtool.WithFunc(ctx, func() {
		defer s.drainer.Done()
		if err := clientConn.Close(); err != nil {
			if errors.Is(err, net.ErrClosed) {
				log.Debug().Msg("connection was already closed")
			} else {
				log.Err(err).Msg("close client connection")
			}
		}
	})
	defer cancel()

	sess, err := s.initiator.InitSession(ctx, sessionID, endpoint, clientConn)
	if err != nil {
		return branchIDFromError(err), err
	}

	branchID := sess.BranchID()
	sessionLogger := enrichConnectionLogger(*log.Ctx(ctx), clientConn)
	return branchID, sess.ServeSQLSession(sessionLogger.WithContext(ctx))
}
