package gateway

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/supatype/db-gateway/initiator"
	"github.com/supatype/db-gateway/internal/routing"
	"github.com/supatype/db-gateway/kafka"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sasl/plain"
)

// kafkaE2EGatewayAddress is where the test runs the gateway's Kafka
// listener. scripts/kafka-e2e.sh sets pg_topics.advertised_host and
// pg_topics.port to it, so Metadata sends the client back through here.
const kafkaE2EGatewayAddress = "localhost:29092"

// TestKafkaGatewayEndToEnd drives a real Kafka client (franz-go) through the
// gateway to a real pg_topics listener. Start the listener first with
// scripts/kafka-e2e.sh up.
func TestKafkaGatewayEndToEnd(t *testing.T) {
	backend := os.Getenv("DB_GATEWAY_KAFKA_IT_BACKEND")
	password := os.Getenv("DB_GATEWAY_KAFKA_IT_PASSWORD")
	if backend == "" || password == "" {
		t.Skip("run scripts/kafka-e2e.sh up, then set DB_GATEWAY_KAFKA_IT_BACKEND and DB_GATEWAY_KAFKA_IT_PASSWORD")
	}
	gw := startKafkaGateway(t, backend)

	t.Run("produce and consume in a group", func(t *testing.T) {
		produceAndConsume(t, gw, password)
	})
	t.Run("metadata points back at the gateway", func(t *testing.T) {
		cl := newKafkaClient(t, gw, "abc123_role.abc123", password)
		req := kmsg.NewPtrMetadataRequest()
		resp, err := req.RequestWith(context.Background(), cl)
		if err != nil {
			t.Fatal(err)
		}
		if len(resp.Brokers) != 1 || fmt.Sprintf("%s:%d", resp.Brokers[0].Host, resp.Brokers[0].Port) != kafkaE2EGatewayAddress {
			t.Fatalf("brokers %+v, want only %s", resp.Brokers, kafkaE2EGatewayAddress)
		}
	})
	t.Run("wrong password is the project's refusal", func(t *testing.T) {
		err := pingErr(t, gw, "abc123_role.abc123", "wrong-password")
		if !errors.Is(err, kerr.SaslAuthenticationFailed) || !strings.Contains(err.Error(), "abc123_role") {
			t.Fatalf("got %v, want the listener's SASL_AUTHENTICATION_FAILED naming abc123_role", err)
		}
	})
	t.Run("unknown tenant is refused by the gateway", func(t *testing.T) {
		err := pingErr(t, gw, "zzz999_role.zzz999", password)
		if !errors.Is(err, kerr.SaslAuthenticationFailed) || !strings.Contains(err.Error(), "unavailable") {
			t.Fatalf("got %v, want SASL_AUTHENTICATION_FAILED from the gateway", err)
		}
	})
	t.Run("bare role name is refused by the gateway", func(t *testing.T) {
		err := pingErr(t, gw, "abc123_role", password)
		if !errors.Is(err, kerr.SaslAuthenticationFailed) {
			t.Fatalf("got %v, want SASL_AUTHENTICATION_FAILED", err)
		}
	})
	for _, addr := range gw.dialed() {
		if addr != "postgres.project-abc123.svc.cluster.local:9092" && addr != "postgres.project-zzz999.svc.cluster.local:9092" {
			t.Fatalf("the gateway dialled %s", addr)
		}
	}
	if n := gw.dialCount("postgres.project-abc123.svc.cluster.local:9092"); n < 2 {
		t.Fatalf("the gateway dialled the project %d times; the client should have come back through it after Metadata", n)
	}
}

func produceAndConsume(t *testing.T, gw *kafkaGateway, password string) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	run := time.Now().UnixNano()
	producer := newKafkaClient(t, gw, "abc123_role.abc123", password)
	const records = 30
	for i := 0; i < records; i++ {
		rec := &kgo.Record{
			Topic: "shop.orders_q",
			Key:   []byte(fmt.Sprintf("order-%d", i%3)),
			Value: []byte(fmt.Sprintf(`{"run":%d,"seq":%d}`, run, i)),
		}
		if err := producer.ProduceSync(ctx, rec).FirstErr(); err != nil {
			t.Fatalf("produce %d: %v", i, err)
		}
	}

	consumer := newKafkaClient(t, gw, "abc123_role.abc123", password,
		kgo.ConsumerGroup(fmt.Sprintf("shop.e2e-%d", run)),
		kgo.ConsumeTopics("shop.orders_q"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
	)
	lastSeq := map[string]int{}
	seen := 0
	for seen < records {
		fetches := consumer.PollFetches(ctx)
		if err := fetches.Err0(); err != nil {
			t.Fatalf("poll after %d records: %v", seen, err)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			var value struct {
				Run int64 `json:"run"`
				Seq int   `json:"seq"`
			}
			if err := json.Unmarshal(r.Value, &value); err != nil {
				t.Fatalf("value %s: %v", r.Value, err)
			}
			if value.Run != run {
				return // an earlier run's record
			}
			if prev, ok := lastSeq[string(r.Key)]; ok && value.Seq <= prev {
				t.Fatalf("key %s: seq %d after %d", r.Key, value.Seq, prev)
			}
			lastSeq[string(r.Key)] = value.Seq
			seen++
		})
	}
	if err := consumer.CommitUncommittedOffsets(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
}

func pingErr(t *testing.T, gw *kafkaGateway, user, password string) error {
	cl := newKafkaClient(t, gw, user, password, kgo.RequestRetries(0))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return cl.Ping(ctx)
}

func newKafkaClient(t *testing.T, gw *kafkaGateway, user, password string, opts ...kgo.Opt) *kgo.Client {
	t.Helper()
	all := append([]kgo.Opt{
		kgo.SeedBrokers(kafkaE2EGatewayAddress),
		kgo.DialTLSConfig(&tls.Config{RootCAs: gw.roots, ServerName: "db.supatype.io", MinVersion: tls.VersionTLS12}),
		kgo.SASL(plain.Auth{User: user, Pass: password}.AsMechanism()),
	}, opts...)
	cl, err := kgo.NewClient(all...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl
}

// kafkaGateway is the gateway's real server with only its Kafka listener,
// dialling the test's pg_topics container for tenant abc123.
type kafkaGateway struct {
	roots *x509.CertPool

	mu    sync.Mutex
	dials []string
}

func (g *kafkaGateway) dialed() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string(nil), g.dials...)
}

func (g *kafkaGateway) dialCount(addr string) int {
	n := 0
	for _, a := range g.dialed() {
		if a == addr {
			n++
		}
	}
	return n
}

func startKafkaGateway(t *testing.T, backend string) *kafkaGateway {
	t.Helper()
	cert := integrationCert(t)
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	g := &kafkaGateway{roots: x509.NewCertPool()}
	g.roots.AddCert(leaf)
	kafkaInit, err := kafka.NewInitiator(kafka.Config{
		Router: routing.NewSupatypeRouter(),
		Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
			g.mu.Lock()
			g.dials = append(g.dials, address)
			g.mu.Unlock()
			if address != "postgres.project-abc123.svc.cluster.local:9092" {
				return nil, &net.DNSError{Err: "no such host", Name: address, IsNotFound: true}
			}
			var d net.Dialer
			return d.DialContext(ctx, network, backend)
		},
		Certs: staticCertificate{cert: cert},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	server := NewServer(endpointInitiator{postgres: initiator.NewRejectInitiator(), kafka: kafkaInit}, ServerConfig{
		KafkaListen:    kafkaE2EGatewayAddress,
		ShutdownSignal: ctx,
	}, nil)
	done := make(chan error, 1)
	go func() { done <- server.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	waitForListener(t, kafkaE2EGatewayAddress)
	return g
}

type staticCertificate struct{ cert *tls.Certificate }

func (s staticCertificate) GetCertificate() (*tls.Certificate, error) { return s.cert, nil }

func waitForListener(t *testing.T, addr string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if c, err := net.DialTimeout("tcp", addr, 200*time.Millisecond); err == nil {
			_ = c.Close()
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("the gateway did not listen on %s", addr)
}
