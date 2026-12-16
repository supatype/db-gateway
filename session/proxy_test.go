package session

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/supatype/db-gateway/internal/routing"

	"github.com/jackc/pgx/v5/pgproto3"
	"go.opentelemetry.io/otel/trace/noop"
)

type recordingDialer struct {
	addresses []string
	conn      net.Conn
	backend   net.Conn
}

func (d *recordingDialer) dial(_ context.Context, _, address string) (net.Conn, error) {
	d.addresses = append(d.addresses, address)
	return d.conn, nil
}

func readStartup(t *testing.T, conn net.Conn) map[string]string {
	t.Helper()
	var lengthBuf [4]byte
	if _, err := io.ReadFull(conn, lengthBuf[:]); err != nil {
		t.Fatalf("read startup length: %v", err)
	}
	length := int(binary.BigEndian.Uint32(lengthBuf[:]))
	if length < 8 || length > 1<<20 {
		t.Fatalf("bad startup length %d", length)
	}
	body := make([]byte, length-4)
	if _, err := io.ReadFull(conn, body); err != nil {
		t.Fatalf("read startup body: %v", err)
	}
	if binary.BigEndian.Uint32(body[0:4]) != pgproto3.ProtocolVersionNumber {
		t.Fatalf("unexpected protocol version")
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
	return params
}

func TestProxyCreateBackendSessionRewritesLogin(t *testing.T) {
	proxyConn, backendConn := net.Pipe()
	defer backendConn.Close()
	dialer := &recordingDialer{conn: proxyConn}
	proxy := NewProxy(ProxyConfig{
		Tracer: noop.NewTracerProvider().Tracer("test"),
		Router: routing.NewSupatypeRouter(),
		Dial:   dialer.dial,
	})
	inbound, inboundPeer := net.Pipe()
	defer inbound.Close()
	defer inboundPeer.Close()

	startup := &pgproto3.StartupMessage{
		ProtocolVersion: pgproto3.ProtocolVersionNumber,
		Parameters: map[string]string{
			"user":             "abc123_role.abc123",
			"database":         "abc123",
			"application_name": "psql",
		},
	}
	type result struct {
		sess Session
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		sess, err := proxy.CreateBackendSession(context.Background(), routing.EndpointTransaction, inbound, startup)
		ch <- result{sess, err}
	}()
	params := readStartup(t, backendConn)
	if params["user"] != "abc123_role" {
		t.Fatalf("rewritten user got %q", params["user"])
	}
	if params["database"] != "abc123" {
		t.Fatalf("database got %q", params["database"])
	}
	if params["application_name"] != "psql" {
		t.Fatalf("application_name got %q", params["application_name"])
	}
	if len(dialer.addresses) != 1 || dialer.addresses[0] != "pgbouncer.project-abc123.svc.cluster.local:6432" {
		t.Fatalf("dial addresses got %+v", dialer.addresses)
	}
	res := <-ch
	if res.err != nil {
		t.Fatalf("CreateBackendSession: %v", res.err)
	}
	if res.sess.BranchID() != "abc123" {
		t.Fatalf("tenant id got %q", res.sess.BranchID())
	}
	_ = proxyConn.Close()
}

func TestProxyRefusesInvalidStartup(t *testing.T) {
	cases := []struct {
		name     string
		params   map[string]string
		endpoint routing.Endpoint
		wantCode string
	}{
		{
			name:     "reserved role",
			params:   map[string]string{"user": "supatype_admin.abc123", "database": "abc123"},
			endpoint: routing.EndpointSession,
			wantCode: "28000",
		},
		{
			name:     "wrong db",
			params:   map[string]string{"user": "abc123_role.abc123", "database": "postgres"},
			endpoint: routing.EndpointSession,
			wantCode: "28000",
		},
		{
			name:     "replication",
			params:   map[string]string{"user": "abc123_role.abc123", "database": "abc123", "replication": "database"},
			endpoint: routing.EndpointSession,
			wantCode: "0A000",
		},
		{
			name:     "startup options",
			params:   map[string]string{"user": "abc123_role.abc123", "database": "abc123", "options": "-c search_path=public"},
			endpoint: routing.EndpointSession,
			wantCode: "0A000",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dialer := &recordingDialer{}
			proxy := NewProxy(ProxyConfig{
				Tracer: noop.NewTracerProvider().Tracer("test"),
				Router: routing.NewSupatypeRouter(),
				Dial:   dialer.dial,
			})
			inbound, peer := net.Pipe()
			defer peer.Close()
			_, err := proxy.CreateBackendSession(context.Background(), tc.endpoint, inbound, &pgproto3.StartupMessage{
				ProtocolVersion: pgproto3.ProtocolVersionNumber,
				Parameters:      tc.params,
			})
			if err == nil {
				t.Fatal("expected refusal")
			}
			var clientErr *routing.ClientError
			if !errors.As(err, &clientErr) {
				t.Fatalf("expected ClientError, got %T: %v", err, err)
			}
			if clientErr.Code != tc.wantCode {
				t.Fatalf("code got %q, want %q", clientErr.Code, tc.wantCode)
			}
			if len(dialer.addresses) != 0 {
				t.Fatalf("dialer called for invalid startup: %+v", dialer.addresses)
			}
		})
	}
}

func TestProxyCancelRoutesThroughStore(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryCancelStore()
	key := BackendKey{PID: 12345, Secret: 0x01020304}
	if err := store.Put(ctx, key, CancelTarget{Address: "pgbouncer.project-abc.svc:6432"}, time.Minute); err != nil {
		t.Fatal(err)
	}
	proxyConn, backendConn := net.Pipe()
	defer backendConn.Close()
	dialer := &recordingDialer{conn: proxyConn}
	proxy := NewProxy(ProxyConfig{
		Tracer:      noop.NewTracerProvider().Tracer("test"),
		Router:      routing.NewSupatypeRouter(),
		Dial:        dialer.dial,
		CancelStore: store,
	})
	req := &pgproto3.CancelRequest{ProcessID: key.PID, SecretKey: []byte{1, 2, 3, 4}}
	done := make(chan error, 1)
	go func() {
		done <- proxy.CancelSession(ctx, req, nil)
	}()

	header := make([]byte, 16)
	if _, err := io.ReadFull(backendConn, header); err != nil {
		t.Fatal(err)
	}
	if binary.BigEndian.Uint32(header[0:4]) != 16 || binary.BigEndian.Uint32(header[4:8]) != 80877102 {
		t.Fatalf("bad cancel header: %v", header[:8])
	}
	if binary.BigEndian.Uint32(header[8:12]) != key.PID || binary.BigEndian.Uint32(header[12:16]) != key.Secret {
		t.Fatalf("bad cancel key: %v", header[8:16])
	}
	if err := <-done; err != nil {
		t.Fatalf("CancelSession: %v", err)
	}
	if len(dialer.addresses) != 1 || dialer.addresses[0] != "pgbouncer.project-abc.svc:6432" {
		t.Fatalf("dial addresses got %+v", dialer.addresses)
	}
}

func TestProxyCancelUnknownKey(t *testing.T) {
	proxy := NewProxy(ProxyConfig{
		Tracer:      noop.NewTracerProvider().Tracer("test"),
		Router:      routing.NewSupatypeRouter(),
		CancelStore: NewMemoryCancelStore(),
	})
	err := proxy.CancelSession(context.Background(), &pgproto3.CancelRequest{ProcessID: 1, SecretKey: []byte{1, 2, 3, 4}}, nil)
	if !IsCancelNotFound(err) {
		t.Fatalf("expected ErrCancelNotFound, got %v", err)
	}
}
