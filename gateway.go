package gateway

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/supatype/db-gateway/initiator"
	"github.com/supatype/db-gateway/internal/routing"
	"github.com/supatype/db-gateway/metrics"
	"github.com/supatype/db-gateway/session"

	"github.com/rs/zerolog/log"
	"go.opentelemetry.io/otel"
	"golang.org/x/sync/errgroup"
)

// Run starts both Postgres listeners and the health/metrics HTTP listener
// until ctx is cancelled, then drains active sessions.
func Run(ctx context.Context, cfg Config) error {
	certs := &fileCertificateSource{certPath: cfg.SSLCertPath, keyPath: cfg.SSLKeyPath}
	if _, err := certs.GetCertificate(); err != nil {
		return err
	}
	tracer := otel.Tracer("db-gateway")

	var lookupStart context.Context
	var cancel context.CancelFunc
	if cfg.CancelRedisURL != "" {
		lookupStart, cancel = context.WithTimeout(ctx, 10*time.Second)
	} else {
		lookupStart, cancel = context.WithCancel(ctx)
	}
	var cancelStore session.CancelStore = session.NewMemoryCancelStore()
	if cfg.CancelRedisURL != "" {
		redisStore, err := session.NewRedisCancelStore(lookupStart, cfg.CancelRedisURL)
		if err != nil {
			cancel()
			return err
		}
		defer func() { _ = redisStore.Close() }()
		cancelStore = redisStore
	}
	cancel()

	router := routing.NewSupatypeRouter()
	router.NamespacePrefix = cfg.TenantNamespacePrefix
	router.DomainSuffix = cfg.BackendDomainSuffix

	gwMetrics := metrics.New()
	dialer := func(dialCtx context.Context, network, address string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(dialCtx, network, address)
	}
	proxy := session.NewProxy(session.ProxyConfig{
		Tracer:      tracer,
		Router:      router,
		Dial:        withTimeoutDial(dialer, cfg.BackendDialTimeout),
		CancelStore: cancelStore,
		CancelTTL:   cfg.CancelTTL,
		Metrics:     gwMetrics,
	})
	sessionInitiator, err := initiator.NewWithSource(tracer, proxy, certs)
	if err != nil {
		return err
	}

	sqlServer := NewServer(sessionInitiator, ServerConfig{
		SessionListen:        cfg.SessionListenAddress,
		TransactionListen:    cfg.TransactionListenAddress,
		RequireProxyHeader:   cfg.RequireProxyHeader,
		DrainingTime:         cfg.DrainingTime,
		ShutdownSignal:       ctx,
		ClientTCPUserTimeout: cfg.ClientTCPUserTimeout,
		MaxConnections:       cfg.MaxConnections,
	}, gwMetrics)

	group, groupCtx := errgroup.WithContext(ctx)
	group.Go(func() error { return sqlServer.Run(groupCtx) })

	if cfg.HealthListenAddress != "" {
		if err := runHealth(groupCtx, group, cfg.HealthListenAddress, gwMetrics); err != nil {
			return err
		}
	}

	err = group.Wait()
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

func withTimeoutDial(dial session.DialFunc, timeout time.Duration) session.DialFunc {
	if timeout <= 0 {
		return dial
	}
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		dialCtx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		return dial(dialCtx, network, address)
	}
}

func runHealth(ctx context.Context, group *errgroup.Group, address string, m *metrics.GatewayMetrics) error {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return fmt.Errorf("listen health endpoint %s: %w", address, err)
	}
	mux := http.NewServeMux()
	health := func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	}
	mux.HandleFunc("/healthz", health)
	mux.HandleFunc("/readyz", health)
	mux.Handle("/metrics", m.Handler())
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	group.Go(func() error {
		err := server.Serve(listener)
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	})
	group.Go(func() error {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Warn().Err(err).Msg("health server shutdown")
		}
		return nil
	})
	return nil
}

// fileCertificateSource caches the key pair loaded from the mounted Secret
// volume and reloads it when cert-manager rotates the files. A failed reload
// keeps the previous certificate in use so a partial write during rotation
// does not break new handshakes.
type fileCertificateSource struct {
	certPath string
	keyPath  string

	mu       sync.Mutex
	cert     *tls.Certificate
	modStamp string
}

func (s *fileCertificateSource) GetCertificate() (*tls.Certificate, error) {
	if s.certPath == "" || s.keyPath == "" {
		return nil, fmt.Errorf("TLS certificate and key paths are required")
	}
	certInfo, err := os.Stat(s.certPath)
	if err != nil {
		return nil, fmt.Errorf("read TLS certificate: %w", err)
	}
	keyInfo, err := os.Stat(s.keyPath)
	if err != nil {
		return nil, fmt.Errorf("read TLS private key: %w", err)
	}
	stamp := fmt.Sprintf("%d:%d:%d:%d", certInfo.ModTime().UnixNano(), certInfo.Size(), keyInfo.ModTime().UnixNano(), keyInfo.Size())

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cert != nil && s.modStamp == stamp {
		return s.cert, nil
	}
	cert, err := tls.LoadX509KeyPair(s.certPath, s.keyPath)
	if err != nil {
		if s.cert != nil {
			// Keep serving the previous valid certificate while cert-manager
			// is still writing the new Secret files.
			return s.cert, nil
		}
		return nil, fmt.Errorf("load TLS certificate: %w", err)
	}
	if s.cert != nil {
		log.Info().Msg("reloaded TLS certificate")
	}
	s.cert = &cert
	s.modStamp = stamp
	return s.cert, nil
}
