// Package observability provides process-local API metrics and readiness checks.
package observability

import (
	"context"
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Readiness checks a dependency used by the API process. Task 9 supplies the
// two MySQL writer and Redis checks; Kafka is deliberately not part of this API.
type Readiness interface {
	Ready(context.Context) error
}

// Metrics contains the API's private Prometheus registry and readiness checks.
type Metrics struct {
	registry *prometheus.Registry
	checks   []Readiness
	http     *prometheus.CounterVec
	latency  *prometheus.HistogramVec
	pulls    *prometheus.CounterVec
	pages    *prometheus.CounterVec
	redis    prometheus.Counter
	batches  prometheus.Histogram
	changes  prometheus.Counter
	versions prometheus.Counter
	locks    prometheus.Counter
}

// Option configures Metrics.
type Option func(*Metrics)

// WithReadiness adds an API dependency readiness check.
func WithReadiness(checks ...Readiness) Option {
	return func(metrics *Metrics) {
		for _, check := range checks {
			if check != nil {
				metrics.checks = append(metrics.checks, check)
			}
		}
	}
}

// NewMetrics creates an isolated registry so independently constructed API
// handlers do not collide in tests or embedded processes.
func NewMetrics(options ...Option) *Metrics {
	metrics := &Metrics{registry: prometheus.NewRegistry()}
	metrics.http = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "bookshelf_http_requests_total", Help: "Completed bookshelf API requests."}, []string{"route", "method", "status", "code"})
	metrics.latency = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "bookshelf_http_request_duration_seconds", Help: "Bookself API request latency."}, []string{"route", "method", "status"})
	metrics.pulls = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "bookshelf_pull_requests_total", Help: "Pull requests by synchronization mode."}, []string{"mode"})
	metrics.pages = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "bookshelf_pull_pages_total", Help: "Returned pull pages."}, []string{"mode", "source"})
	metrics.redis = prometheus.NewCounter(prometheus.CounterOpts{Name: "bookshelf_pull_redis_errors_total", Help: "Redis errors while creating or reading pull sessions."})
	metrics.batches = prometheus.NewHistogram(prometheus.HistogramOpts{Name: "bookshelf_upload_batch_items", Help: "Items received per upload batch.", Buckets: []float64{1, 10, 25, 50, 100, 200}})
	metrics.changes = prometheus.NewCounter(prometheus.CounterOpts{Name: "bookshelf_upload_changes_total", Help: "Changed bookshelf states from uploads."})
	metrics.versions = prometheus.NewCounter(prometheus.CounterOpts{Name: "bookshelf_upload_version_conflicts_total", Help: "Stale upload cache version conflicts."})
	metrics.locks = prometheus.NewCounter(prometheus.CounterOpts{Name: "bookshelf_upload_lock_conflicts_total", Help: "Busy upload version locks."})
	metrics.registry.MustRegister(metrics.http, metrics.latency, metrics.pulls, metrics.pages, metrics.redis, metrics.batches, metrics.changes, metrics.versions, metrics.locks)
	metrics.http.WithLabelValues("shelf_list", "GET", "200", "OK")
	for _, option := range options {
		option(metrics)
	}
	return metrics
}

// PrometheusHandler exposes the isolated registry in Prometheus text format.
func (m *Metrics) PrometheusHandler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// ObserveHTTP records a completed API request.
func (m *Metrics) ObserveHTTP(route, method, status, code string, seconds float64) {
	m.http.WithLabelValues(route, method, status, code).Inc()
	m.latency.WithLabelValues(route, method, status).Observe(seconds)
}

// ObservePull records a completed pull response page.
func (m *Metrics) ObservePull(mode, source string) {
	m.pulls.WithLabelValues(mode).Inc()
	m.pages.WithLabelValues(mode, source).Inc()
}

// ObserveRedisError records a Redis session failure.
func (m *Metrics) ObserveRedisError() { m.redis.Inc() }

// ObserveUpload records batch size and state changes from a successful upload.
func (m *Metrics) ObserveUpload(items, changes int) {
	m.batches.Observe(float64(items))
	m.changes.Add(float64(changes))
}

// ObserveVersionConflict records an optimistic cache-version conflict.
func (m *Metrics) ObserveVersionConflict() { m.versions.Inc() }

// ObserveLockConflict records an upload clock-lock conflict.
func (m *Metrics) ObserveLockConflict() { m.locks.Inc() }

// Ready succeeds only when every API dependency is ready.
func (m *Metrics) Ready(ctx context.Context) error {
	for _, check := range m.checks {
		if err := check.Ready(ctx); err != nil {
			return err
		}
	}
	return nil
}
