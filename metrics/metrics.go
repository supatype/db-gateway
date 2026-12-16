// Package metrics exposes the gateway's Prometheus metrics. It replaces
// Xata's OTel-only reporter with a small Prometheus registry served by the
// health listener on /metrics.
package metrics

import (
	"context"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const (
	ProtocolWire = "wire"

	DirectionClientToBackend = "client_to_backend"
	DirectionBackendToClient = "backend_to_client"
)

// GatewayMetrics is nil-safe: a nil receiver records nothing, so tests can
// run sessions without a registry.
type GatewayMetrics struct {
	registry           *prometheus.Registry
	connections        prometheus.Gauge
	connectionDuration prometheus.Histogram
	requestsTotal      prometheus.Counter
	requestDuration    prometheus.Histogram
	bytesForwarded     *prometheus.CounterVec
}

// New builds a private registry with the gateway's metrics registered.
func New() *GatewayMetrics {
	registry := prometheus.NewRegistry()
	m := &GatewayMetrics{
		registry: registry,
		connections: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "supatype_gateway_connections_active",
			Help: "number of active client connections",
		}),
		connectionDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "supatype_gateway_connection_duration_seconds",
			Help:    "duration of client connections",
			Buckets: []float64{0.1, 0.5, 1, 5, 15, 60, 300, 900, 3600},
		}),
		requestsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "supatype_gateway_requests_total",
			Help: "total number of proxied requests",
		}),
		requestDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "supatype_gateway_request_duration_seconds",
			Help:    "duration of proxied requests",
			Buckets: prometheus.DefBuckets,
		}),
		bytesForwarded: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "supatype_gateway_bytes_forwarded_total",
			Help: "bytes forwarded between client and backend, by direction",
		}, []string{"direction"}),
	}
	registry.MustRegister(m.connections, m.connectionDuration, m.requestsTotal, m.requestDuration, m.bytesForwarded)
	return m
}

// Handler returns the Prometheus HTTP handler for this registry.
func (m *GatewayMetrics) Handler() http.Handler {
	if m == nil {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "metrics unavailable", http.StatusServiceUnavailable)
		})
	}
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

func (m *GatewayMetrics) ConnectionStart(_ context.Context, _ string) {
	if m == nil {
		return
	}
	m.connections.Inc()
}

func (m *GatewayMetrics) ConnectionEnd(_ context.Context, _ string, duration time.Duration) {
	if m == nil {
		return
	}
	m.connections.Dec()
	m.connectionDuration.Observe(duration.Seconds())
}

func (m *GatewayMetrics) RecordRequest(_ context.Context, _ string, _ bool, duration time.Duration) {
	if m == nil {
		return
	}
	m.requestsTotal.Inc()
	m.requestDuration.Observe(duration.Seconds())
}

func (m *GatewayMetrics) RecordBytesForwarded(_ context.Context, direction string, n int64) {
	if m == nil || n <= 0 {
		return
	}
	m.bytesForwarded.WithLabelValues(direction).Add(float64(n))
}
