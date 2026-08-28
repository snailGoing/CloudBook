package observability_test

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/snailGoing/CloudBook/internal/observability"
	"github.com/snailGoing/CloudBook/internal/routing"
)

func TestAPIMetricsExposePullSessionMySQLPoolTransactionAndCommitUnknown(t *testing.T) {
	db, _, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	metrics := observability.NewMetrics(observability.WithMySQLPools(map[string]*sql.DB{"0": db}))
	metrics.ObservePull("FULL", "redis", 4096)
	metrics.ObserveMySQLTransaction("upload", 25*time.Millisecond)
	metrics.ObserveCommitUnknown("upload")

	body := scrape(t, metrics.PrometheusHandler())
	for _, expected := range []string{
		`bookshelf_pull_session_bytes_sum 4096`,
		`bookshelf_mysql_pool_open_connections{cluster="0"}`,
		`bookshelf_mysql_transaction_duration_seconds_sum{operation="upload"} 0.025`,
		`bookshelf_mysql_commit_unknown_total{operation="upload"} 1`,
	} {
		if !strings.Contains(body, expected) {
			t.Fatalf("metrics missing %q:\n%s", expected, body)
		}
	}
}

func TestRelayMetricsExposeReadinessOutboxBacklogPublishRetryAndDead(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	route := routing.Route{ClusterID: "0", Writer: db, OutboxTable: "outbox_event_01"}
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT status, COUNT(*), COALESCE(TIMESTAMPDIFF(MICROSECOND, MIN(created_at), UTC_TIMESTAMP(3)) / 1000000, 0)
		FROM ` + "`outbox_event_01`" + ` GROUP BY status`)).
		WillReturnRows(sqlmock.NewRows([]string{"status", "count", "age_seconds"}).
			AddRow(uint8(0), uint64(2), float64(5)).
			AddRow(uint8(3), uint64(1), float64(0)))
	metrics := observability.NewRelayMetrics(
		[]observability.Readiness{fakeReadiness{err: errors.New("Kafka unavailable")}},
		map[string]*sql.DB{"0": db},
		[]routing.Route{route},
	)
	metrics.ObserveOutboxPublished(route, 250*time.Millisecond)
	metrics.ObserveOutboxRetry(route, false)
	metrics.ObserveOutboxRetry(route, true)

	if err := metrics.Ready(context.Background()); err == nil {
		t.Fatal("Ready() error = nil, want dependency failure")
	}
	body := scrape(t, metrics.PrometheusHandler())
	for _, expected := range []string{
		`bookshelf_outbox_events{cluster="0",status="PENDING",table="outbox_event_01"} 2`,
		`bookshelf_outbox_events{cluster="0",status="DEAD",table="outbox_event_01"} 1`,
		`bookshelf_outbox_oldest_age_seconds{cluster="0",table="outbox_event_01"} 5`,
		`bookshelf_outbox_publish_latency_seconds_sum{cluster="0",table="outbox_event_01"} 0.25`,
		`bookshelf_outbox_retries_total{cluster="0",table="outbox_event_01"} 2`,
		`bookshelf_outbox_dead_total{cluster="0",table="outbox_event_01"} 1`,
	} {
		if !strings.Contains(body, expected) {
			t.Fatalf("metrics missing %q:\n%s", expected, body)
		}
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("Outbox metric query: %v", err)
	}
}

func TestRelayHandlerSeparatesLivenessFromDependencyReadiness(t *testing.T) {
	check := &mutableReadiness{err: errors.New("Kafka unavailable")}
	metricsRegistry := observability.NewRelayMetrics([]observability.Readiness{check}, nil, nil)
	metricsRegistry.ObserveOutboxPublished(routing.Route{ClusterID: "0", OutboxTable: "outbox_event_00"}, time.Second)
	handler := observability.NewRelayHandler(metricsRegistry)

	live := httptest.NewRecorder()
	handler.ServeHTTP(live, httptest.NewRequest(http.MethodGet, "/health/live", nil))
	if live.Code != http.StatusOK || strings.TrimSpace(live.Body.String()) != `{"status":"ok"}` {
		t.Fatalf("live response = %d %q, want 200 status ok", live.Code, live.Body.String())
	}

	ready := httptest.NewRecorder()
	handler.ServeHTTP(ready, httptest.NewRequest(http.MethodGet, "/health/ready", nil))
	if ready.Code != http.StatusServiceUnavailable || strings.TrimSpace(ready.Body.String()) != `{"status":"not_ready"}` {
		t.Fatalf("unready response = %d %q, want 503 not_ready", ready.Code, ready.Body.String())
	}

	check.err = nil
	ready = httptest.NewRecorder()
	handler.ServeHTTP(ready, httptest.NewRequest(http.MethodGet, "/health/ready", nil))
	if ready.Code != http.StatusOK || strings.TrimSpace(ready.Body.String()) != `{"status":"ok"}` {
		t.Fatalf("ready response = %d %q, want 200 status ok", ready.Code, ready.Body.String())
	}

	metrics := httptest.NewRecorder()
	handler.ServeHTTP(metrics, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if metrics.Code != http.StatusOK || !strings.Contains(metrics.Body.String(), "bookshelf_outbox_publish_latency_seconds") {
		t.Fatalf("metrics response = %d %q", metrics.Code, metrics.Body.String())
	}
}

type fakeReadiness struct{ err error }

func (check fakeReadiness) Ready(context.Context) error { return check.err }

type mutableReadiness struct{ err error }

func (check *mutableReadiness) Ready(context.Context) error { return check.err }

func scrape(t *testing.T, handler http.Handler) string {
	t.Helper()
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("metrics status = %d body=%s", response.Code, response.Body.String())
	}
	return response.Body.String()
}
