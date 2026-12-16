package initiator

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
	"errors"
	"math/big"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/supatype/db-gateway/internal/routing"
	"github.com/supatype/db-gateway/session"

	"github.com/jackc/pgx/v5/pgproto3"
	"go.opentelemetry.io/otel/trace/noop"
)

type stubSession struct{ branch string }

func (s *stubSession) BranchID() string                      { return s.branch }
func (s *stubSession) ServeSQLSession(context.Context) error { return nil }

type recordingHandler struct {
	mu       sync.Mutex
	endpoint routing.Endpoint
	startup  *pgproto3.StartupMessage
	cancel   *pgproto3.CancelRequest
	calls    int
}

func (h *recordingHandler) CreateBackendSession(_ context.Context, endpoint routing.Endpoint, _ net.Conn, startup *pgproto3.StartupMessage) (session.Session, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.calls++
	h.endpoint = endpoint
	params := make(map[string]string, len(startup.Parameters))
	for k, v := range startup.Parameters {
		params[k] = v
	}
	h.startup = &pgproto3.StartupMessage{ProtocolVersion: startup.ProtocolVersion, Parameters: params}
	return &stubSession{branch: "tenant1"}, nil
}

func (h *recordingHandler) CancelSession(_ context.Context, req *pgproto3.CancelRequest, _ net.Conn) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.cancel = req
	return nil
}

func testCert(t *testing.T) *tls.Certificate {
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

func startupBytes(t *testing.T, user, database string) []byte {
	t.Helper()
	msg := &pgproto3.StartupMessage{
		ProtocolVersion: pgproto3.ProtocolVersionNumber,
		Parameters:      map[string]string{"user": user, "database": database},
	}
	data, err := msg.Encode(nil)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

var sslRequestBytes = []byte{0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f}

type initResult struct {
	sess session.Session
	err  error
}

func TestInitiatorClassicTLSStartup(t *testing.T) {
	handler := &recordingHandler{}
	initiator, err := New(noop.NewTracerProvider().Tracer("test"), handler, testCert(t))
	if err != nil {
		t.Fatal(err)
	}
	client, server := net.Pipe()
	defer client.Close()
	_ = client.SetDeadline(time.Now().Add(5 * time.Second))

	resultCh := make(chan initResult, 1)
	go func() {
		sess, err := initiator.InitSession(context.Background(), "s1", routing.EndpointTransaction, server)
		resultCh <- initResult{sess, err}
	}()

	if _, err := client.Write(sslRequestBytes); err != nil {
		t.Fatal(err)
	}
	var response [1]byte
	if _, err := client.Read(response[:]); err != nil {
		t.Fatalf("read SSL response: %v", err)
	}
	if response[0] != 'S' {
		t.Fatalf("SSL response got %q", response[0])
	}
	tlsClient := tls.Client(client, &tls.Config{InsecureSkipVerify: true})
	if err := tlsClient.Handshake(); err != nil {
		t.Fatalf("TLS handshake: %v", err)
	}
	if _, err := tlsClient.Write(startupBytes(t, "abc_role.abc", "abc")); err != nil {
		t.Fatal(err)
	}
	res := <-resultCh
	if res.err != nil {
		t.Fatalf("InitSession: %v", res.err)
	}
	if res.sess == nil {
		t.Fatal("nil session")
	}
	handler.mu.Lock()
	defer handler.mu.Unlock()
	if handler.endpoint != routing.EndpointTransaction {
		t.Fatalf("endpoint got %q", handler.endpoint)
	}
	if handler.startup == nil || handler.startup.Parameters["user"] != "abc_role.abc" || handler.startup.Parameters["database"] != "abc" {
		t.Fatalf("startup got %+v", handler.startup)
	}
}

func TestInitiatorDirectTLSStartup(t *testing.T) {
	handler := &recordingHandler{}
	initiator, err := New(noop.NewTracerProvider().Tracer("test"), handler, testCert(t))
	if err != nil {
		t.Fatal(err)
	}
	client, server := net.Pipe()
	defer client.Close()
	_ = client.SetDeadline(time.Now().Add(5 * time.Second))

	resultCh := make(chan initResult, 1)
	go func() {
		sess, err := initiator.InitSession(context.Background(), "s1", routing.EndpointSession, server)
		resultCh <- initResult{sess, err}
	}()
	tlsClient := tls.Client(client, &tls.Config{InsecureSkipVerify: true})
	if err := tlsClient.Handshake(); err != nil {
		t.Fatalf("direct TLS handshake: %v", err)
	}
	if _, err := tlsClient.Write(startupBytes(t, "abc_role.abc", "abc")); err != nil {
		t.Fatal(err)
	}
	res := <-resultCh
	if res.err != nil {
		t.Fatalf("InitSession: %v", res.err)
	}
}

func TestInitiatorAcceptsPlaintextCancelRequest(t *testing.T) {
	handler := &recordingHandler{}
	initiator, err := New(noop.NewTracerProvider().Tracer("test"), handler, testCert(t))
	if err != nil {
		t.Fatal(err)
	}
	client, server := net.Pipe()
	defer client.Close()
	_ = client.SetDeadline(time.Now().Add(5 * time.Second))

	resultCh := make(chan initResult, 1)
	go func() {
		sess, err := initiator.InitSession(context.Background(), "s1", routing.EndpointSession, server)
		resultCh <- initResult{sess, err}
	}()
	cancel := &pgproto3.CancelRequest{ProcessID: 1234, SecretKey: []byte{0, 0, 0x12, 0x34}}
	data, err := cancel.Encode(nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(data) != 16 || binary.BigEndian.Uint32(data[4:8]) != 80877102 {
		t.Fatalf("unexpected cancel encoding: %x", data)
	}
	if _, err := client.Write(data); err != nil {
		t.Fatal(err)
	}
	res := <-resultCh
	if res.err != nil {
		t.Fatalf("InitSession: %v", res.err)
	}
	handler.mu.Lock()
	defer handler.mu.Unlock()
	if handler.cancel == nil || handler.cancel.ProcessID != 1234 || !bytes.Equal(handler.cancel.SecretKey, []byte{0, 0, 0x12, 0x34}) {
		t.Fatalf("cancel got %+v", handler.cancel)
	}
	if handler.calls != 0 {
		t.Fatalf("backend session should not be created for cancel")
	}
}

func TestInitiatorRefusesPlaintextStartup(t *testing.T) {
	handler := &recordingHandler{}
	initiator, err := New(noop.NewTracerProvider().Tracer("test"), handler, testCert(t))
	if err != nil {
		t.Fatal(err)
	}
	client, server := net.Pipe()
	defer client.Close()
	_ = client.SetDeadline(time.Now().Add(5 * time.Second))

	resultCh := make(chan initResult, 1)
	go func() {
		sess, err := initiator.InitSession(context.Background(), "s1", routing.EndpointSession, server)
		resultCh <- initResult{sess, err}
	}()
	if _, err := client.Write(startupBytes(t, "abc_role.abc", "abc")); err != nil {
		t.Fatal(err)
	}
	response := make([]byte, 256)
	n, readErr := client.Read(response)
	if readErr != nil {
		t.Fatalf("read refusal: %v", readErr)
	}
	if !bytes.Contains(response[:n], []byte("SSL required")) {
		t.Fatalf("unexpected refusal: %q", response[:n])
	}
	res := <-resultCh
	if !errors.Is(res.err, ErrorSSLRequired) {
		t.Fatalf("error got %v, want ErrorSSLRequired", res.err)
	}
	handler.mu.Lock()
	defer handler.mu.Unlock()
	if handler.calls != 0 {
		t.Fatal("backend session should not be created for plaintext startup")
	}
}
