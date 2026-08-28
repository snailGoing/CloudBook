package observability

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/snailGoing/CloudBook/internal/routing"
)

// RelayMetrics owns the Relay process registry, readiness, and Outbox metrics.
type RelayMetrics struct {
	registry *prometheus.Registry
	checks   []Readiness
	publish  *prometheus.HistogramVec
	retries  *prometheus.CounterVec
	dead     *prometheus.CounterVec
	tx       *prometheus.HistogramVec
	commits  *prometheus.CounterVec
}

// NewRelayMetrics creates an isolated Relay registry. Outbox state and age are
// collected from MySQL on scrape so process restarts cannot reset backlog data.
func NewRelayMetrics(checks []Readiness, pools map[string]*sql.DB, targets []routing.Route) *RelayMetrics {
	metrics := &RelayMetrics{registry: prometheus.NewRegistry(), checks: append([]Readiness(nil), checks...)}
	metrics.publish = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "bookshelf_outbox_publish_latency_seconds", Help: "Time from Outbox creation through publication."}, []string{"cluster", "table"})
	metrics.retries = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "bookshelf_outbox_retries_total", Help: "Outbox events scheduled for retry, including terminal attempts."}, []string{"cluster", "table"})
	metrics.dead = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "bookshelf_outbox_dead_total", Help: "Outbox events moved to DEAD."}, []string{"cluster", "table"})
	metrics.tx = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "bookshelf_mysql_transaction_duration_seconds", Help: "MySQL transaction duration by operation."}, []string{"operation"})
	metrics.commits = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "bookshelf_mysql_commit_unknown_total", Help: "MySQL write commits with an unknown result."}, []string{"operation"})
	metrics.registry.MustRegister(metrics.publish, metrics.retries, metrics.dead, metrics.tx, metrics.commits)
	registerMySQLPools(metrics.registry, pools)
	metrics.registry.MustRegister(newOutboxCollector(targets))
	return metrics
}

// PrometheusHandler exposes the Relay registry.
func (m *RelayMetrics) PrometheusHandler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// NewRelayHandler exposes the Relay process liveness, dependency readiness,
// and private Prometheus registry.
func NewRelayHandler(metrics *RelayMetrics) http.Handler {
	if metrics == nil {
		metrics = NewRelayMetrics(nil, nil, nil)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health/live", func(response http.ResponseWriter, _ *http.Request) {
		writeRelayHealth(response, http.StatusOK, "ok")
	})
	mux.HandleFunc("GET /health/ready", func(response http.ResponseWriter, request *http.Request) {
		if err := metrics.Ready(request.Context()); err != nil {
			writeRelayHealth(response, http.StatusServiceUnavailable, "not_ready")
			return
		}
		writeRelayHealth(response, http.StatusOK, "ok")
	})
	mux.Handle("GET /metrics", metrics.PrometheusHandler())
	return mux
}

func writeRelayHealth(response http.ResponseWriter, status int, health string) {
	response.Header().Set("Content-Type", "application/json; charset=utf-8")
	response.WriteHeader(status)
	_ = json.NewEncoder(response).Encode(struct {
		Status string `json:"status"`
	}{Status: health})
}

// Ready succeeds only when every Relay dependency is ready.
func (m *RelayMetrics) Ready(ctx context.Context) error {
	for _, check := range m.checks {
		if err := check.Ready(ctx); err != nil {
			return err
		}
	}
	return nil
}

// ObserveOutboxPublished records end-to-end publication latency.
func (m *RelayMetrics) ObserveOutboxPublished(route routing.Route, duration time.Duration) {
	if duration < 0 {
		duration = 0
	}
	m.publish.WithLabelValues(route.ClusterID, route.OutboxTable).Observe(duration.Seconds())
}

// ObserveOutboxRetry records retry scheduling and terminal DEAD transitions.
func (m *RelayMetrics) ObserveOutboxRetry(route routing.Route, dead bool) {
	m.retries.WithLabelValues(route.ClusterID, route.OutboxTable).Inc()
	if dead {
		m.dead.WithLabelValues(route.ClusterID, route.OutboxTable).Inc()
	}
}

// ObserveMySQLTransaction records one completed Relay storage transaction.
func (m *RelayMetrics) ObserveMySQLTransaction(operation string, duration time.Duration) {
	m.tx.WithLabelValues(operation).Observe(duration.Seconds())
}

// ObserveCommitUnknown records a write whose COMMIT result was ambiguous.
func (m *RelayMetrics) ObserveCommitUnknown(operation string) {
	m.commits.WithLabelValues(operation).Inc()
}

type outboxCollector struct {
	targets []routing.Route
	events  *prometheus.Desc
	oldest  *prometheus.Desc
	errors  *prometheus.Desc
}

func newOutboxCollector(targets []routing.Route) *outboxCollector {
	return &outboxCollector{
		targets: append([]routing.Route(nil), targets...),
		events:  prometheus.NewDesc("bookshelf_outbox_events", "Durable Outbox rows by status.", []string{"cluster", "table", "status"}, nil),
		oldest:  prometheus.NewDesc("bookshelf_outbox_oldest_age_seconds", "Age of the oldest pending or processing Outbox event.", []string{"cluster", "table"}, nil),
		errors:  prometheus.NewDesc("bookshelf_outbox_collect_errors", "Whether collecting one Outbox target failed.", []string{"cluster", "table"}, nil),
	}
}

func (collector *outboxCollector) Describe(descriptions chan<- *prometheus.Desc) {
	descriptions <- collector.events
	descriptions <- collector.oldest
	descriptions <- collector.errors
}

func (collector *outboxCollector) Collect(metrics chan<- prometheus.Metric) {
	for _, target := range collector.targets {
		counts, oldest, err := collectOutboxTarget(target)
		if err != nil {
			metrics <- prometheus.MustNewConstMetric(collector.errors, prometheus.GaugeValue, 1, target.ClusterID, target.OutboxTable)
			continue
		}
		metrics <- prometheus.MustNewConstMetric(collector.errors, prometheus.GaugeValue, 0, target.ClusterID, target.OutboxTable)
		for status, label := range outboxStatusLabels {
			metrics <- prometheus.MustNewConstMetric(collector.events, prometheus.GaugeValue, float64(counts[status]), target.ClusterID, target.OutboxTable, label)
		}
		metrics <- prometheus.MustNewConstMetric(collector.oldest, prometheus.GaugeValue, oldest, target.ClusterID, target.OutboxTable)
	}
}

var outboxStatusLabels = map[uint8]string{0: "PENDING", 1: "PROCESSING", 2: "SENT", 3: "DEAD"}

func collectOutboxTarget(target routing.Route) (map[uint8]uint64, float64, error) {
	if target.Writer == nil || !validOutboxTable(target.OutboxTable) {
		return nil, 0, fmt.Errorf("invalid Outbox metric target")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	rows, err := target.Writer.QueryContext(ctx, `SELECT status, COUNT(*), COALESCE(TIMESTAMPDIFF(MICROSECOND, MIN(created_at), UTC_TIMESTAMP(3)) / 1000000, 0)
		FROM `+"`"+target.OutboxTable+"`"+` GROUP BY status`)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	counts := make(map[uint8]uint64, len(outboxStatusLabels))
	oldest := float64(0)
	for rows.Next() {
		var status uint8
		var count uint64
		var age float64
		if err := rows.Scan(&status, &count, &age); err != nil {
			return nil, 0, err
		}
		if _, valid := outboxStatusLabels[status]; !valid {
			return nil, 0, fmt.Errorf("invalid Outbox status %d", status)
		}
		counts[status] = count
		if status <= 1 && age > oldest {
			oldest = age
		}
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return counts, oldest, nil
}

func validOutboxTable(table string) bool {
	switch table {
	case "outbox_event_00", "outbox_event_01", "outbox_event_02", "outbox_event_03":
		return true
	default:
		return false
	}
}
