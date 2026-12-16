package gateway

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"fmt"
	"io"
	"math/big"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/supatype/db-gateway/initiator"
	"github.com/supatype/db-gateway/internal/routing"
	"github.com/supatype/db-gateway/metrics"
	"github.com/supatype/db-gateway/session"

	"github.com/jackc/pgx/v5/pgproto3"
	"go.opentelemetry.io/otel/trace/noop"
)

type integrationRouter struct {
	mu         sync.Mutex
	addresses  map[routing.Endpoint]string
	endpoints  []routing.Endpoint
	baseRouter *routing.SupatypeRouter
}

func (r *integrationRouter) Resolve(ctx context.Context, endpoint routing.Endpoint, user, database string) (routing.Route, error) {
	route, err := r.baseRouter.Resolve(ctx, endpoint, user, database)
	if err != nil {
		return routing.Route{}, err
	}
	r.mu.Lock()
	r.endpoints = append(r.endpoints, endpoint)
	r.mu.Unlock()
	route.Address = r.addresses[endpoint]
	return route, nil
}

func integrationCert(t *testing.T) *tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "db.supatype.io"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"db.supatype.io"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return &tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func freeTCPAddress(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

func readStartupMessage(conn net.Conn) (map[string]string, error) {
	var lengthBuf [4]byte
	if _, err := io.ReadFull(conn, lengthBuf[:]); err != nil {
		return nil, err
	}
	length := int(binary.BigEndian.Uint32(lengthBuf[:]))
	if length < 8 || length > 1<<20 {
		return nil, fmt.Errorf("bad startup length %d", length)
	}
	body := make([]byte, length-4)
	if _, err := io.ReadFull(conn, body); err != nil {
		return nil, err
	}
	params := map[string]string{}
	parts := bytes.Split(body[4:], []byte{0})
	for i := 0; i+1 < len(parts); i += 2 {
		key := string(parts[i])
		if key == "" {
			break
		}
		params[key] = string(parts[i+1])
	}
	return params, nil
}

func backendKeyMessage(pid, secret uint32) []byte {
	msg := make([]byte, 13)
	msg[0] = 'K'
	binary.BigEndian.PutUint32(msg[1:5], 12)
	binary.BigEndian.PutUint32(msg[5:9], pid)
	binary.BigEndian.PutUint32(msg[9:13], secret)
	return msg
}

func startupPacket(t *testing.T, user, database string) []byte {
	t.Helper()
	data, err := (&pgproto3.StartupMessage{
		ProtocolVersion: pgproto3.ProtocolVersionNumber,
		Parameters:      map[string]string{"user": user, "database": database},
	}).Encode(nil)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

var sslRequest = []byte{0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f}

func proxyHeader(port int) string {
	return fmt.Sprintf("PROXY TCP4 203.0.113.10 127.0.0.1 55555 %d\r\n", port)
}

func clientTLSStartup(t *testing.T, addr string, port int, user, database string) (*tls.Conn, net.Conn) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial gateway: %v", err)
	}
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := conn.Write([]byte(proxyHeader(port))); err != nil {
		t.Fatalf("write PROXY header: %v", err)
	}
	if _, err := conn.Write(sslRequest); err != nil {
		t.Fatalf("write SSLRequest: %v", err)
	}
	var sslResponse [1]byte
	if _, err := io.ReadFull(conn, sslResponse[:]); err != nil {
		t.Fatalf("read SSLResponse: %v", err)
	}
	if sslResponse[0] != 'S' {
		t.Fatalf("SSL response got %q", sslResponse[0])
	}
	tlsConn := tls.Client(conn, &tls.Config{InsecureSkipVerify: true})
	if err := tlsConn.Handshake(); err != nil {
		t.Fatalf("TLS handshake: %v", err)
	}
	if _, err := tlsConn.Write(startupPacket(t, user, database)); err != nil {
		t.Fatalf("write startup: %v", err)
	}
	return tlsConn, conn
}

func TestGatewayEndToEndRoutingAndCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Session backend: receives the rewritten startup, returns BackendKeyData,
	// then accepts the routed CancelRequest on a second connection.
	sessionListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer sessionListener.Close()
	sessionParamsCh := make(chan map[string]string, 1)
	cancelCh := make(chan []byte, 1)
	go func() {
		startupConn, err := sessionListener.Accept()
		if err != nil {
			return
		}
		params, err := readStartupMessage(startupConn)
		if err != nil {
			return
		}
		sessionParamsCh <- params
		_, _ = startupConn.Write(backendKeyMessage(4242, 0x11223344))
		// Keep session open until the test closes it through the gateway.
		cancelConn, err := sessionListener.Accept()
		if err != nil {
			return
		}
		defer cancelConn.Close()
		data := make([]byte, 16)
		if _, err := io.ReadFull(cancelConn, data); err == nil {
			cancelCh <- data
		}
		_ = startupConn.Close()
	}()

	txListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer txListener.Close()
	txParamsCh := make(chan map[string]string, 1)
	go func() {
		conn, err := txListener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		params, err := readStartupMessage(conn)
		if err != nil {
			return
		}
		txParamsCh <- params
	}()

	router := &integrationRouter{
		addresses: map[routing.Endpoint]string{
			routing.EndpointSession:     sessionListener.Addr().String(),
			routing.EndpointTransaction: txListener.Addr().String(),
		},
		baseRouter: routing.NewSupatypeRouter(),
	}
	store := session.NewMemoryCancelStore()
	gwMetrics := metrics.New()
	tracer := noop.NewTracerProvider().Tracer("test")
	proxy := session.NewProxy(session.ProxyConfig{
		Tracer:      tracer,
		Router:      router,
		CancelStore: store,
		CancelTTL:   time.Hour,
		Metrics:     gwMetrics,
	})
	tlsInitiator, err := initiator.New(tracer, proxy, integrationCert(t))
	if err != nil {
		t.Fatal(err)
	}
	sessionAddr := freeTCPAddress(t)
	transactionAddr := freeTCPAddress(t)
	sqlServer := NewServer(tlsInitiator, ServerConfig{
		SessionListen:      sessionAddr,
		TransactionListen:  transactionAddr,
		RequireProxyHeader: true,
		DrainingTime:       time.Second,
		ShutdownSignal:     ctx,
	}, gwMetrics)
	serverDone := make(chan error, 1)
	go func() { serverDone <- sqlServer.Run(ctx) }()
	time.Sleep(50 * time.Millisecond)

	// 1. Session connection through PROXY + TLS. Backend sees the rewritten login.
	client, rawConn := clientTLSStartup(t, sessionAddr, 5432, "abc123_role.abc123", "abc123")
	defer client.Close()
	defer rawConn.Close()
	var keyBytes [13]byte
	if _, err := io.ReadFull(client, keyBytes[:]); err != nil {
		t.Fatalf("read BackendKeyData from gateway: %v", err)
	}
	if keyBytes[0] != 'K' {
		t.Fatalf("first backend message got %q", keyBytes[0])
	}
	select {
	case params := <-sessionParamsCh:
		if params["user"] != "abc123_role" || params["database"] != "abc123" {
			t.Fatalf("session backend startup got %+v", params)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("session backend did not receive startup")
	}

	// The gateway stores the mapping asynchronously after writing to the client.
	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, ok, _ := store.Get(context.Background(), session.BackendKey{PID: 4242, Secret: 0x11223344}); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("cancel key was not stored")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// 2. Transaction connection goes to the transaction backend.
	txClient, txRaw := clientTLSStartup(t, transactionAddr, 6432, "abc123_role.abc123", "abc123")
	defer txClient.Close()
	defer txRaw.Close()
	select {
	case params := <-txParamsCh:
		if params["user"] != "abc123_role" || params["database"] != "abc123" {
			t.Fatalf("transaction backend startup got %+v", params)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("transaction backend did not receive startup")
	}

	// 3. Plaintext CancelRequest through the proxy header reaches the session backend.
	cancelConn, err := net.DialTimeout("tcp", sessionAddr, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_ = cancelConn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := cancelConn.Write([]byte(proxyHeader(5432))); err != nil {
		t.Fatal(err)
	}
	cancelPacket, err := (&pgproto3.CancelRequest{ProcessID: 4242, SecretKey: []byte{0x11, 0x22, 0x33, 0x44}}).Encode(nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cancelConn.Write(cancelPacket); err != nil {
		t.Fatal(err)
	}
	_ = cancelConn.Close()
	select {
	case got := <-cancelCh:
		if !bytes.Equal(got, cancelPacket) {
			t.Fatalf("cancel packet got %x, want %x", got, cancelPacket)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("session backend did not receive CancelRequest")
	}

	// Router saw both endpoint modes.
	router.mu.Lock()
	if len(router.endpoints) < 2 || router.endpoints[0] != routing.EndpointSession || router.endpoints[1] != routing.EndpointTransaction {
		t.Fatalf("router endpoints got %+v", router.endpoints)
	}
	router.mu.Unlock()

	// 4. A connection without the required PROXY header is refused.
	bare, err := net.DialTimeout("tcp", sessionAddr, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer bare.Close()
	_ = bare.SetDeadline(time.Now().Add(3 * time.Second))
	_, _ = bare.Write(sslRequest)
	var resp [1]byte
	n, readErr := bare.Read(resp[:])
	if readErr == nil && n > 0 && resp[0] == 'S' {
		t.Fatal("connection without PROXY header was accepted")
	}

	_ = client.Close()
	_ = txClient.Close()
	cancel()
	select {
	case <-serverDone:
	case <-time.After(5 * time.Second):
		t.Fatal("server did not stop")
	}
}
