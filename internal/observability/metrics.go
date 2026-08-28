// Package observability provides process-local API metrics and readiness checks.
package observability

import (
	"context"
	"database/sql"
	"net/http"
	"time"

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
	sessions prometheus.Histogram
	batches  prometheus.Histogram
	changes  prometheus.Counter
	versions prometheus.Counter
	locks    prometheus.Counter
	tx       *prometheus.HistogramVec
	commits  *prometheus.CounterVec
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

// WithMySQLPools exports database/sql pool statistics for each cluster.
func WithMySQLPools(pools map[string]*sql.DB) Option {
	return func(metrics *Metrics) {
		registerMySQLPools(metrics.registry, pools)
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
	metrics.sessions = prometheus.NewHistogram(prometheus.HistogramOpts{Name: "bookshelf_pull_session_bytes", Help: "Encoded bytes stored for Redis pull sessions.", Buckets: prometheus.ExponentialBuckets(1024, 4, 7)})
	metrics.batches = prometheus.NewHistogram(prometheus.HistogramOpts{Name: "bookshelf_upload_batch_items", Help: "Items received per upload batch.", Buckets: []float64{1, 10, 25, 50, 100, 200}})
	metrics.changes = prometheus.NewCounter(prometheus.CounterOpts{Name: "bookshelf_upload_changes_total", Help: "Changed bookshelf states from uploads."})
	metrics.versions = prometheus.NewCounter(prometheus.CounterOpts{Name: "bookshelf_upload_version_conflicts_total", Help: "Stale upload cache version conflicts."})
	metrics.locks = prometheus.NewCounter(prometheus.CounterOpts{Name: "bookshelf_upload_lock_conflicts_total", Help: "Busy upload version locks."})
	metrics.tx = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "bookshelf_mysql_transaction_duration_seconds", Help: "MySQL transaction duration by operation."}, []string{"operation"})
	metrics.commits = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "bookshelf_mysql_commit_unknown_total", Help: "MySQL write commits with an unknown result."}, []string{"operation"})
	metrics.registry.MustRegister(metrics.http, metrics.latency, metrics.pulls, metrics.pages, metrics.redis, metrics.sessions, metrics.batches, metrics.changes, metrics.versions, metrics.locks, metrics.tx, metrics.commits)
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
func (m *Metrics) ObservePull(mode, source string, sessionBytes int) {
	m.pulls.WithLabelValues(mode).Inc()
	m.pages.WithLabelValues(mode, source).Inc()
	if sessionBytes > 0 {
		m.sessions.Observe(float64(sessionBytes))
	}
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

// ObserveMySQLTransaction records one completed transaction attempt.
func (m *Metrics) ObserveMySQLTransaction(operation string, duration time.Duration) {
	m.tx.WithLabelValues(operation).Observe(duration.Seconds())
}

// ObserveCommitUnknown records a write whose COMMIT result was ambiguous.
func (m *Metrics) ObserveCommitUnknown(operation string) {
	m.commits.WithLabelValues(operation).Inc()
}

// Ready succeeds only when every API dependency is ready.
func (m *Metrics) Ready(ctx context.Context) error {
	for _, check := range m.checks {
		if err := check.Ready(ctx); err != nil {
			return err
		}
	}
	return nil
}

func registerMySQLPools(registry *prometheus.Registry, pools map[string]*sql.DB) {
	for cluster, pool := range pools {
		cluster, pool := cluster, pool
		if pool == nil {
			continue
		}
		labels := prometheus.Labels{"cluster": cluster}
		registry.MustRegister(
			prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "bookshelf_mysql_pool_open_connections", Help: "Open MySQL pool connections.", ConstLabels: labels}, func() float64 { return float64(pool.Stats().OpenConnections) }),
			prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "bookshelf_mysql_pool_in_use_connections", Help: "In-use MySQL pool connections.", ConstLabels: labels}, func() float64 { return float64(pool.Stats().InUse) }),
			prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "bookshelf_mysql_pool_idle_connections", Help: "Idle MySQL pool connections.", ConstLabels: labels}, func() float64 { return float64(pool.Stats().Idle) }),
			prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "bookshelf_mysql_pool_wait_total", Help: "MySQL pool waits for a connection.", ConstLabels: labels}, func() float64 { return float64(pool.Stats().WaitCount) }),
		)
	}
}
