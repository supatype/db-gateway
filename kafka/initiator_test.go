package kafka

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
	"fmt"
	"math/big"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/supatype/db-gateway/internal/routing"

	"github.com/twmb/franz-go/pkg/kmsg"
)

const goodPassword = "right-password"

// fakeListener plays a project's pg_topics listener: it answers the login
// exchange and then echoes every request with its own tenant id, so a test
// can see which project a frame reached.
type fakeListener struct {
	tenant   string
	role     string
	versions []kmsg.ApiVersionsResponseApiKey
	addr     string

	mu       sync.Mutex
	logins   []string // the PLAIN messages it received, raw
	requests []int16  // the API keys it received after login
}

func startFakeListener(t *testing.T, tenant string) *fakeListener {
	t.Helper()
	f := &fakeListener{tenant: tenant, role: strings.ReplaceAll(tenant, "-", "_") + "_role", versions: apiVersions}
	l, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{testCert(t, "postgres")}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	f.addr = l.Addr().String()
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go f.serve(c)
		}
	}()
	return f
}

func (f *fakeListener) loginsSeen() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.logins...)
}

func (f *fakeListener) requestsSeen() []int16 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int16(nil), f.requests...)
}

func (f *fakeListener) serve(c net.Conn) {
	defer c.Close()
	authed := false
	for {
		frame, err := readFrame(c, DefaultMaxFrameBytes*2)
		if err != nil {
			return
		}
		if authed {
			f.echo(c, frame)
			continue
		}
		req, err := parseRequest(frame)
		if err != nil {
			return
		}
		switch req.key {
		case keyApiVersions:
			resp := kmsg.NewPtrApiVersionsResponse()
			resp.SetVersion(req.version)
			resp.ApiKeys = f.versions
			_ = writeAll(c, encodeResponse(resp, req.correlationID))
		case keySaslHandshake:
			resp := kmsg.NewPtrSASLHandshakeResponse()
			resp.SetVersion(req.version)
			resp.SupportedMechanisms = []string{"PLAIN"}
			_ = writeAll(c, encodeResponse(resp, req.correlationID))
		case keySaslAuthenticate:
			authed = f.authenticate(c, req)
			if !authed {
				return
			}
		default:
			return
		}
	}
}

func (f *fakeListener) authenticate(c net.Conn, req request) bool {
	body := kmsg.NewPtrSASLAuthenticateRequest()
	body.SetVersion(req.version)
	if err := body.ReadFrom(req.body); err != nil {
		return false
	}
	f.mu.Lock()
	f.logins = append(f.logins, string(body.SASLAuthBytes))
	f.mu.Unlock()
	resp := kmsg.NewPtrSASLAuthenticateResponse()
	resp.SetVersion(req.version)
	ok := string(body.SASLAuthBytes) == "\x00"+f.role+"\x00"+goodPassword
	if !ok {
		resp.ErrorCode = errSaslAuthenticationFailed
		msg := "authentication failed: password authentication failed for user \"" + f.role + "\""
		resp.ErrorMessage = &msg
	}
	_ = writeAll(c, encodeResponse(resp, req.correlationID))
	return ok
}

// echo answers a request with its correlation id, this listener's tenant and
// the request's own bytes after the header.
func (f *fakeListener) echo(c net.Conn, frame []byte) {
	key := int16(binary.BigEndian.Uint16(frame))
	f.mu.Lock()
	f.requests = append(f.requests, key)
	f.mu.Unlock()
	out := binary.BigEndian.AppendUint32(nil, 0)
	out = append(out, frame[4:8]...)
	out = append(out, f.tenant+"|"...)
	out = append(out, frame[requestHeaderFixedBytes:]...)
	binary.BigEndian.PutUint32(out, uint32(len(out)-4))
	_ = writeAll(c, out)
}

// gatewayUnderTest runs the Kafka initiator on a local port, dialling the
// fake listeners by the address the real router gives each tenant.
type gatewayUnderTest struct {
	addr string

	mu     sync.Mutex
	dialed []string
}

func startGateway(t *testing.T, listeners ...*fakeListener) *gatewayUnderTest {
	t.Helper()
	g := &gatewayUnderTest{}
	byAddress := map[string]string{}
	router := routing.NewSupatypeRouter()
	for _, f := range listeners {
		byAddress[fmt.Sprintf("postgres.project-%s.svc.cluster.local:9092", f.tenant)] = f.addr
	}
	cert := testCert(t, "kafka.supatype.io")
	init, err := NewInitiator(Config{
		Router: router,
		Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
			g.mu.Lock()
			g.dialed = append(g.dialed, address)
			g.mu.Unlock()
			target, ok := byAddress[address]
			if !ok {
				return nil, &net.DNSError{Err: "no such host", Name: address, IsNotFound: true}
			}
			var d net.Dialer
			return d.DialContext(ctx, network, target)
		},
		Certs:       staticCerts{&cert},
		AuthTimeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	g.addr = l.Addr().String()
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				sess, err := init.InitSession(context.Background(), "test", routing.EndpointKafka, c)
				if err != nil {
					return
				}
				_ = sess.ServeSQLSession(context.Background())
			}()
		}
	}()
	return g
}

func (g *gatewayUnderTest) dialedAddresses() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string(nil), g.dialed...)
}

type staticCerts struct{ cert *tls.Certificate }

func (s staticCerts) GetCertificate() (*tls.Certificate, error) { return s.cert, nil }

// kafkaClient writes real Kafka request frames, encoded by kmsg.
type kafkaClient struct {
	t    *testing.T
	conn net.Conn
	next int32
}

func dialClient(t *testing.T, g *gatewayUnderTest) *kafkaClient {
	t.Helper()
	conn, err := tls.Dial("tcp", g.addr, &tls.Config{InsecureSkipVerify: true}) //nolint:gosec // test certificate
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	t.Cleanup(func() { _ = conn.Close() })
	return &kafkaClient{t: t, conn: conn, next: 100}
}

func (c *kafkaClient) send(req kmsg.Request) int32 {
	c.t.Helper()
	c.next++
	id := "test-client"
	if err := writeAll(c.conn, encodeRequest(req, c.next, &id)); err != nil {
		c.t.Fatalf("send: %v", err)
	}
	return c.next
}

func (c *kafkaClient) roundTrip(req kmsg.Request, resp kmsg.Response) {
	c.t.Helper()
	id := c.send(req)
	frame, err := readResponseFrame(c.conn)
	if err != nil {
		c.t.Fatalf("read answer to key %d: %v", req.Key(), err)
	}
	resp.SetVersion(req.GetVersion())
	if err := decodeResponse(frame, id, resp); err != nil {
		c.t.Fatalf("decode answer to key %d: %v", req.Key(), err)
	}
}

// login runs ApiVersions, SaslHandshake and SaslAuthenticate as a client
// does, and returns the SaslAuthenticate answer.
func (c *kafkaClient) login(plain string) *kmsg.SASLAuthenticateResponse {
	c.t.Helper()
	versions := kmsg.NewPtrApiVersionsRequest()
	versions.SetVersion(3)
	versions.ClientSoftwareName = "test"
	versions.ClientSoftwareVersion = "1"
	vresp := kmsg.NewPtrApiVersionsResponse()
	c.roundTrip(versions, vresp)
	if vresp.ErrorCode != 0 || len(vresp.ApiKeys) != len(apiVersions) {
		c.t.Fatalf("ApiVersions: error %d with %d keys", vresp.ErrorCode, len(vresp.ApiKeys))
	}
	hs := kmsg.NewPtrSASLHandshakeRequest()
	hs.SetVersion(1)
	hs.Mechanism = "PLAIN"
	hsResp := kmsg.NewPtrSASLHandshakeResponse()
	c.roundTrip(hs, hsResp)
	if hsResp.ErrorCode != 0 {
		c.t.Fatalf("SaslHandshake error %d", hsResp.ErrorCode)
	}
	auth := kmsg.NewPtrSASLAuthenticateRequest()
	auth.SetVersion(2)
	auth.SASLAuthBytes = []byte(plain)
	authResp := kmsg.NewPtrSASLAuthenticateResponse()
	c.roundTrip(auth, authResp)
	return authResp
}

// echo sends a Metadata request and returns the tenant of the listener
// that answered it.
func (c *kafkaClient) echo() string {
	c.t.Helper()
	req := kmsg.NewPtrMetadataRequest()
	req.SetVersion(1)
	c.send(req)
	frame, err := readFrame(c.conn, DefaultMaxFrameBytes)
	if err != nil {
		c.t.Fatalf("read echo: %v", err)
	}
	if got := int32(binary.BigEndian.Uint32(frame)); got != c.next {
		c.t.Fatalf("echo correlation id %d, want %d", got, c.next)
	}
	tenant, _, ok := strings.Cut(string(frame[4:]), "|")
	if !ok {
		c.t.Fatalf("echo %q has no tenant", frame)
	}
	return tenant
}

// sendRaw writes bytes as they are, for frames kmsg would never produce.
func (c *kafkaClient) sendRaw(b []byte) {
	c.t.Helper()
	if _, err := c.conn.Write(b); err != nil {
		c.t.Fatalf("send raw: %v", err)
	}
}

// expectClosed fails unless the gateway closes the connection within a
// second, well inside the gateway's login timeout, without another answer.
func (c *kafkaClient) expectClosed() {
	c.t.Helper()
	_ = c.conn.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, 1)
	n, err := c.conn.Read(buf)
	if n != 0 || err == nil {
		c.t.Fatalf("expected the gateway to close the connection, read %d bytes", n)
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		c.t.Fatalf("the gateway kept the connection open")
	}
}

func plain(user, password string) string { return "\x00" + user + "\x00" + password }

func TestValidLoginReachesItsTenant(t *testing.T) {
	abc := startFakeListener(t, "abc123")
	def := startFakeListener(t, "def456")
	g := startGateway(t, abc, def)

	c := dialClient(t, g)
	if resp := c.login(plain("abc123_role.abc123", goodPassword)); resp.ErrorCode != 0 {
		t.Fatalf("login: error %d %v", resp.ErrorCode, resp.ErrorMessage)
	}
	if tenant := c.echo(); tenant != "abc123" {
		t.Fatalf("request reached %q, want abc123", tenant)
	}
	if got := abc.loginsSeen(); len(got) != 1 || got[0] != plain("abc123_role", goodPassword) {
		t.Fatalf("listener got logins %q, want the user without the tenant suffix", got)
	}
	if got := def.loginsSeen(); len(got) != 0 {
		t.Fatalf("the other tenant's listener saw logins %q", got)
	}
	if got := g.dialedAddresses(); len(got) != 1 || got[0] != "postgres.project-abc123.svc.cluster.local:9092" {
		t.Fatalf("dialled %q", got)
	}
}

func TestStagingLoginReachesTheStagingEnvironment(t *testing.T) {
	stg := startFakeListener(t, "abc123-staging")
	stg.role = "abc123_stg_role"
	prod := startFakeListener(t, "abc123")
	g := startGateway(t, stg, prod)

	c := dialClient(t, g)
	if resp := c.login(plain("abc123_stg_role.abc123-staging", goodPassword)); resp.ErrorCode != 0 {
		t.Fatalf("login: error %d %v", resp.ErrorCode, resp.ErrorMessage)
	}
	if tenant := c.echo(); tenant != "abc123-staging" {
		t.Fatalf("request reached %q, want abc123-staging", tenant)
	}
}

func TestRefusedLoginsNeverReachAProject(t *testing.T) {
	abc := startFakeListener(t, "abc123")
	g := startGateway(t, abc)
	cases := map[string]string{
		"unknown tenant":           plain("zzz999_role.zzz999", goodPassword),
		"no tenant suffix":         plain("abc123_role", goodPassword),
		"another tenant's role":    plain("def456_role.abc123", goodPassword),
		"reserved role":            plain("supatype_admin.abc123", goodPassword),
		"postgres superuser":       plain("postgres.abc123", goodPassword),
		"malformed tenant":         plain("abc123_role.ABC123", goodPassword),
		"authzid of another user":  "supatype_admin\x00abc123_role.abc123\x00" + goodPassword,
		"two parts":                "abc123_role.abc123\x00" + goodPassword,
		"four parts":               plain("abc123_role.abc123", goodPassword) + "\x00extra",
		"empty user":               plain("", goodPassword),
		"tenant suffix only":       plain(".abc123", goodPassword),
		"trailing dot":             plain("abc123_role.", goodPassword),
		"nul smuggled in password": plain("abc123_role.zzz999", "x\x00abc123_role"),
	}
	for name, message := range cases {
		t.Run(name, func(t *testing.T) {
			c := dialClient(t, g)
			resp := c.login(message)
			if resp.ErrorCode != errSaslAuthenticationFailed {
				t.Fatalf("error %d, want %d", resp.ErrorCode, errSaslAuthenticationFailed)
			}
			if resp.ErrorMessage == nil || strings.Contains(*resp.ErrorMessage, "svc.cluster.local") {
				t.Fatalf("message %v is missing or names a backend", resp.ErrorMessage)
			}
			c.expectClosed()
		})
	}
	if got := abc.loginsSeen(); len(got) != 0 {
		t.Fatalf("a refused login reached the listener: %q", got)
	}
	for _, addr := range g.dialedAddresses() {
		if addr != "postgres.project-zzz999.svc.cluster.local:9092" {
			t.Fatalf("a refused login dialled %s", addr)
		}
	}
}

func TestUnknownTenantGetsAnAnswerNotATimeout(t *testing.T) {
	g := startGateway(t)
	c := dialClient(t, g)
	resp := c.login(plain("zzz999_role.zzz999", goodPassword))
	if resp.ErrorCode != errSaslAuthenticationFailed || resp.ErrorMessage == nil ||
		!strings.Contains(*resp.ErrorMessage, "unavailable") {
		t.Fatalf("got error %d %v", resp.ErrorCode, resp.ErrorMessage)
	}
	if strings.Contains(*resp.ErrorMessage, "zzz999.svc") {
		t.Fatalf("message names the backend: %s", *resp.ErrorMessage)
	}
}

func TestProjectAuthFailureIsPassedBack(t *testing.T) {
	abc := startFakeListener(t, "abc123")
	g := startGateway(t, abc)
	c := dialClient(t, g)
	resp := c.login(plain("abc123_role.abc123", "wrong"))
	if resp.ErrorCode != errSaslAuthenticationFailed {
		t.Fatalf("error %d, want %d", resp.ErrorCode, errSaslAuthenticationFailed)
	}
	want := `authentication failed: password authentication failed for user "abc123_role"`
	if resp.ErrorMessage == nil || *resp.ErrorMessage != want {
		t.Fatalf("message %v, want the project's own %q", resp.ErrorMessage, want)
	}
	c.expectClosed()
}

func TestMalformedFramesAreRefused(t *testing.T) {
	abc := startFakeListener(t, "abc123")
	g := startGateway(t, abc)
	frameOf := func(size int32, body []byte) []byte {
		return append(binary.BigEndian.AppendUint32(nil, uint32(size)), body...)
	}
	header := func(key, version int16, clientIDLen int16) []byte {
		b := binary.BigEndian.AppendUint16(nil, uint16(key))
		b = binary.BigEndian.AppendUint16(b, uint16(version))
		b = binary.BigEndian.AppendUint32(b, 7)
		return binary.BigEndian.AppendUint16(b, uint16(clientIDLen))
	}
	cases := map[string][]byte{
		"negative size":                 frameOf(-1, nil),
		"size below a header":           frameOf(3, []byte{0, 18, 0}),
		"oversized before login":        frameOf(preAuthFrameBytes+1, nil),
		"huge size":                     frameOf(0x7fffffff, nil),
		"client id past the frame":      frameOf(10, header(keyApiVersions, 0, 200)),
		"bad client id length":          frameOf(10, header(keyApiVersions, 0, -7)),
		"produce before login":          frameOf(10, header(0, 9, -1)),
		"metadata before login":         frameOf(10, header(3, 12, -1)),
		"unknown key":                   frameOf(10, header(9999, 0, -1)),
		"handshake v0":                  frameOf(16, append(header(keySaslHandshake, 0, -1), 0, 5, 'P', 'L', 'A', 'I', 'N')[:16]),
		"authenticate before handshake": frameOf(15, append(header(keySaslAuthenticate, 0, -1), 0, 0, 0, 1, 0)),
		"truncated handshake body":      frameOf(12, append(header(keySaslHandshake, 1, -1), 0, 9)),
	}
	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			c := dialClient(t, g)
			c.sendRaw(raw)
			c.expectClosed()
		})
	}
	if got := abc.loginsSeen(); len(got) != 0 {
		t.Fatalf("a malformed exchange reached the listener: %q", got)
	}
}

func TestUnsupportedMechanismIsRefused(t *testing.T) {
	g := startGateway(t)
	c := dialClient(t, g)
	hs := kmsg.NewPtrSASLHandshakeRequest()
	hs.SetVersion(1)
	hs.Mechanism = "SCRAM-SHA-256"
	resp := kmsg.NewPtrSASLHandshakeResponse()
	c.roundTrip(hs, resp)
	if resp.ErrorCode != errUnsupportedSaslMechanism {
		t.Fatalf("error %d, want %d", resp.ErrorCode, errUnsupportedSaslMechanism)
	}
	c.expectClosed()
}

func TestNewerApiVersionsGetsTheTableInV0(t *testing.T) {
	g := startGateway(t)
	c := dialClient(t, g)
	req := kmsg.NewPtrApiVersionsRequest()
	req.SetVersion(4)
	id := c.send(req)
	frame, err := readResponseFrame(c.conn)
	if err != nil {
		t.Fatal(err)
	}
	resp := kmsg.NewPtrApiVersionsResponse()
	resp.SetVersion(0)
	if err := decodeResponse(frame, id, resp); err != nil {
		t.Fatal(err)
	}
	if resp.ErrorCode != errUnsupportedVersion || len(resp.ApiKeys) != len(apiVersions) {
		t.Fatalf("error %d with %d keys", resp.ErrorCode, len(resp.ApiKeys))
	}
}

func TestOversizedFrameAfterLoginIsRefused(t *testing.T) {
	abc := startFakeListener(t, "abc123")
	g := startGateway(t, abc)
	c := dialClient(t, g)
	if resp := c.login(plain("abc123_role.abc123", goodPassword)); resp.ErrorCode != 0 {
		t.Fatalf("login: error %d", resp.ErrorCode)
	}
	big := binary.BigEndian.AppendUint32(nil, uint32(DefaultMaxFrameBytes+1))
	big = append(big, 0, 0, 0, 9, 0, 0, 0, 1)
	c.sendRaw(big)
	c.expectClosed()
	if got := abc.requestsSeen(); len(got) != 0 {
		t.Fatalf("the oversized frame reached the listener as keys %v", got)
	}
}

func TestSecondLoginAfterAuthenticationIsRefused(t *testing.T) {
	abc := startFakeListener(t, "abc123")
	def := startFakeListener(t, "def456")
	g := startGateway(t, abc, def)
	for _, key := range []int16{keySaslHandshake, keySaslAuthenticate} {
		t.Run(fmt.Sprint(key), func(t *testing.T) {
			c := dialClient(t, g)
			if resp := c.login(plain("abc123_role.abc123", goodPassword)); resp.ErrorCode != 0 {
				t.Fatalf("login: error %d", resp.ErrorCode)
			}
			var req kmsg.Request
			if key == keySaslHandshake {
				hs := kmsg.NewPtrSASLHandshakeRequest()
				hs.SetVersion(1)
				hs.Mechanism = "PLAIN"
				req = hs
			} else {
				auth := kmsg.NewPtrSASLAuthenticateRequest()
				auth.SetVersion(2)
				auth.SASLAuthBytes = []byte(plain("def456_role.def456", goodPassword))
				req = auth
			}
			c.send(req)
			c.expectClosed()
		})
	}
	if got := abc.requestsSeen(); len(got) != 0 {
		t.Fatalf("a second login reached the listener as keys %v", got)
	}
	if got := def.loginsSeen(); len(got) != 0 {
		t.Fatalf("a second login reached another tenant: %q", got)
	}
}

func TestListenerOfferingLessIsRefused(t *testing.T) {
	abc := startFakeListener(t, "abc123")
	abc.versions = append([]kmsg.ApiVersionsResponseApiKey(nil), apiVersions...)
	abc.versions[4].MaxVersion = 7 // Produce up to v7, below the gateway's v9
	g := startGateway(t, abc)
	c := dialClient(t, g)
	resp := c.login(plain("abc123_role.abc123", goodPassword))
	if resp.ErrorCode != errSaslAuthenticationFailed {
		t.Fatalf("error %d, want %d", resp.ErrorCode, errSaslAuthenticationFailed)
	}
	c.expectClosed()
	if got := abc.loginsSeen(); len(got) != 0 {
		t.Fatalf("the gateway logged in to a listener that offers less: %q", got)
	}
}

func TestConcurrentTenantsNeverSeeEachOther(t *testing.T) {
	tenants := []*fakeListener{startFakeListener(t, "abc123"), startFakeListener(t, "def456"), startFakeListener(t, "ghi789")}
	g := startGateway(t, tenants...)
	const clients, requests = 24, 40
	var wg sync.WaitGroup
	errs := make(chan error, clients)
	for i := 0; i < clients; i++ {
		f := tenants[i%len(tenants)]
		wg.Add(1)
		go func(i int, f *fakeListener) {
			defer wg.Done()
			errs <- concurrentClient(t, g, f, i, requests)
		}(i, f)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
}

func concurrentClient(t *testing.T, g *gatewayUnderTest, f *fakeListener, i, requests int) error {
	conn, err := tls.Dial("tcp", g.addr, &tls.Config{InsecureSkipVerify: true}) //nolint:gosec // test certificate
	if err != nil {
		return err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	c := &kafkaClient{t: t, conn: conn}
	if err := loginQuietly(c, plain(f.role+"."+f.tenant, goodPassword)); err != nil {
		return err
	}
	for r := 0; r < requests; r++ {
		payload := fmt.Sprintf("client-%d-request-%d", i, r)
		req := kmsg.NewPtrMetadataRequest()
		req.SetVersion(1)
		req.Topics = []kmsg.MetadataRequestTopic{{Topic: &payload}}
		c.next++
		if _, err := conn.Write(encodeRequest(req, c.next, nil)); err != nil {
			return err
		}
		frame, err := readFrame(conn, DefaultMaxFrameBytes)
		if err != nil {
			return err
		}
		if int32(binary.BigEndian.Uint32(frame)) != c.next {
			return fmt.Errorf("client %d got correlation id %d, want %d", i, binary.BigEndian.Uint32(frame), c.next)
		}
		if !bytes.HasPrefix(frame[4:], []byte(f.tenant+"|")) || !bytes.Contains(frame, []byte(payload)) {
			return fmt.Errorf("client %d of %s got %q", i, f.tenant, frame[4:])
		}
	}
	return nil
}

func loginQuietly(c *kafkaClient, message string) error {
	hs := kmsg.NewPtrSASLHandshakeRequest()
	hs.SetVersion(1)
	hs.Mechanism = "PLAIN"
	c.next++
	if _, err := c.conn.Write(encodeRequest(hs, c.next, nil)); err != nil {
		return err
	}
	if _, err := readResponseFrame(c.conn); err != nil {
		return err
	}
	auth := kmsg.NewPtrSASLAuthenticateRequest()
	auth.SetVersion(1)
	auth.SASLAuthBytes = []byte(message)
	c.next++
	if _, err := c.conn.Write(encodeRequest(auth, c.next, nil)); err != nil {
		return err
	}
	frame, err := readResponseFrame(c.conn)
	if err != nil {
		return err
	}
	resp := kmsg.NewPtrSASLAuthenticateResponse()
	resp.SetVersion(1)
	if err := decodeResponse(frame, c.next, resp); err != nil {
		return err
	}
	if resp.ErrorCode != 0 {
		return fmt.Errorf("login error %d", resp.ErrorCode)
	}
	return nil
}

func TestParsePlain(t *testing.T) {
	got, err := parsePlain([]byte("abc\x00abc\x00pw"))
	if err != nil || got.user != "abc" || got.password != "pw" {
		t.Fatalf("authzid equal to user: %+v %v", got, err)
	}
	if string(got.encode()) != "\x00abc\x00pw" {
		t.Fatalf("encode %q", got.encode())
	}
	if _, err := parsePlain([]byte("other\x00abc\x00pw")); err == nil {
		t.Fatal("authzid of another user was accepted")
	}
}

func testCert(t *testing.T, name string) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: name},
		DNSNames:     []string{name},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}
