package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/snailGoing/CloudBook/internal/config"
	"github.com/snailGoing/CloudBook/internal/domain"
	"github.com/snailGoing/CloudBook/internal/observability"
	"github.com/snailGoing/CloudBook/internal/relay"
	"github.com/snailGoing/CloudBook/internal/routing"
	mysqlstore "github.com/snailGoing/CloudBook/internal/storage/mysql"
)

func TestRunChecksKafkaReadinessAndCleansUpOnFailure(t *testing.T) {
	wantErr := errors.New("Kafka unavailable")
	kafka := &fakeKafkaConnection{readyErr: wantErr}
	closedClusters := 0
	deps := testDependencies()
	deps.closeClusters = func(map[string]*sql.DB) error {
		closedClusters++
		return nil
	}
	deps.openKafka = func(context.Context, config.Config) (kafkaConnection, relay.Publisher, error) {
		return kafka, fakePublisher{}, nil
	}

	err := run(context.Background(), testConfig(), deps)
	if !errors.Is(err, wantErr) {
		t.Fatalf("run() error = %v, want %v", err, wantErr)
	}
	if got := observability.ProcessErrorCodeOf(err); got != observability.ProcessErrorKafka {
		t.Fatalf("run() error category = %q, want %q", got, observability.ProcessErrorKafka)
	}
	if kafka.readyCalls != 1 || kafka.closeCalls != 1 || closedClusters != 1 {
		t.Fatalf("calls = Kafka ready:%d Kafka close:%d cluster close:%d, want 1 each", kafka.readyCalls, kafka.closeCalls, closedClusters)
	}
}

func TestRunConstructsExactlyEightTargetsAndStopsOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	kafka := &fakeKafkaConnection{}
	closedClusters := 0
	started := make(chan struct{})
	var relayConfig relay.Config
	deps := testDependencies()
	deps.closeClusters = func(map[string]*sql.DB) error {
		closedClusters++
		return nil
	}
	deps.openKafka = func(context.Context, config.Config) (kafkaConnection, relay.Publisher, error) {
		return kafka, fakePublisher{}, nil
	}
	deps.newRelay = func(_ relay.OutboxStore, _ relay.Publisher, cfg relay.Config) relayRunner {
		relayConfig = cfg
		return relayRunnerFunc(func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			return nil
		})
	}

	done := make(chan error, 1)
	go func() { done <- run(ctx, testConfig(), deps) }()
	<-started
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("run() error = %v", err)
	}

	if len(relayConfig.Targets) != 8 {
		t.Fatalf("target count = %d, want 8", len(relayConfig.Targets))
	}
	for index, target := range relayConfig.Targets {
		wantCluster := fmt.Sprintf("%d", index/4)
		wantTable := fmt.Sprintf("outbox_event_%02d", index%4)
		if target.ClusterID != wantCluster || target.OutboxTable != wantTable || target.Writer == nil {
			t.Fatalf("target %d = (%q, %q, %p), want (%q, %q, non-nil)", index, target.ClusterID, target.OutboxTable, target.Writer, wantCluster, wantTable)
		}
	}
	if relayConfig.LeaseDuration != 45*time.Second || relayConfig.PollInterval != 2*time.Second || relayConfig.BatchSize != 75 || relayConfig.MaxRetries != 7 || relayConfig.InitialBackoff != 3*time.Second || relayConfig.MaxBackoff != 2*time.Minute {
		t.Fatalf("relay config = %#v", relayConfig)
	}
	if kafka.readyCalls != 1 || kafka.closeCalls != 1 || closedClusters != 1 {
		t.Fatalf("calls = Kafka ready:%d Kafka close:%d cluster close:%d, want 1 each", kafka.readyCalls, kafka.closeCalls, closedClusters)
	}
}

func TestRunPropagatesRelayFailureAndClosesResourcesOnce(t *testing.T) {
	wantErr := errors.New("claim failed")
	kafka := &fakeKafkaConnection{}
	closedClusters := 0
	deps := testDependencies()
	deps.closeClusters = func(map[string]*sql.DB) error {
		closedClusters++
		return nil
	}
	deps.openKafka = func(context.Context, config.Config) (kafkaConnection, relay.Publisher, error) {
		return kafka, fakePublisher{}, nil
	}
	deps.newRelay = func(relay.OutboxStore, relay.Publisher, relay.Config) relayRunner {
		return relayRunnerFunc(func(context.Context) error { return wantErr })
	}

	err := run(context.Background(), testConfig(), deps)
	if !errors.Is(err, wantErr) {
		t.Fatalf("run() error = %v, want %v", err, wantErr)
	}
	if got := observability.ProcessErrorCodeOf(err); got != observability.ProcessErrorRelayRuntime {
		t.Fatalf("run() error category = %q, want %q", got, observability.ProcessErrorRelayRuntime)
	}
	if kafka.closeCalls != 1 || closedClusters != 1 {
		t.Fatalf("cleanup calls = Kafka:%d clusters:%d, want 1 each", kafka.closeCalls, closedClusters)
	}
}

func TestRunWiresExactRelayReadinessMetricsAndObservers(t *testing.T) {
	clusters := map[string]*sql.DB{"0": {}, "1": {}}
	kafka := &fakeKafkaConnection{}
	var checks []observability.Readiness
	var metricPools map[string]*sql.DB
	var metricTargets []routing.Route
	var repositoryObserver mysqlstore.Observer
	var relayConfig relay.Config
	var handlerMetrics *observability.RelayMetrics
	var serverAddr string
	var servedWorker relayRunner
	var servedServer httpServer
	var serveTimeout time.Duration

	deps := testDependencies()
	deps.openClusters = func(context.Context, config.Config) (map[string]*sql.DB, error) { return clusters, nil }
	deps.openKafka = func(context.Context, config.Config) (kafkaConnection, relay.Publisher, error) {
		return kafka, fakePublisher{}, nil
	}
	metrics := observability.NewRelayMetrics(nil, nil, nil)
	deps.newMetrics = func(gotChecks []observability.Readiness, gotPools map[string]*sql.DB, gotTargets []routing.Route) *observability.RelayMetrics {
		checks = append(checks, gotChecks...)
		metricPools = gotPools
		metricTargets = append(metricTargets, gotTargets...)
		return metrics
	}
	deps.newRepository = func(observer mysqlstore.Observer) relay.OutboxStore {
		repositoryObserver = observer
		return fakeOutboxStore{}
	}
	worker := relayRunnerFunc(func(context.Context) error { return nil })
	deps.newRelay = func(_ relay.OutboxStore, _ relay.Publisher, cfg relay.Config) relayRunner {
		relayConfig = cfg
		return worker
	}
	deps.newHandler = func(got *observability.RelayMetrics) http.Handler {
		handlerMetrics = got
		return http.NewServeMux()
	}
	server := &stubHTTPServer{listen: func() error { return nil }, shutdown: func(context.Context) error { return nil }}
	deps.newServer = func(cfg config.Config, _ http.Handler) httpServer {
		serverAddr = cfg.RelayHTTPAddr
		return server
	}
	deps.serve = func(_ context.Context, gotWorker relayRunner, gotServer httpServer, timeout time.Duration) error {
		servedWorker = gotWorker
		servedServer = gotServer
		serveTimeout = timeout
		return nil
	}

	cfg := testConfig()
	if err := run(context.Background(), cfg, deps); err != nil {
		t.Fatalf("run() error = %v", err)
	}

	wantNames := []string{"mysql-writer-0", "mysql-writer-1", "kafka"}
	if len(checks) != len(wantNames) {
		t.Fatalf("readiness check count = %d, want %d", len(checks), len(wantNames))
	}
	for index, check := range checks {
		named, ok := check.(interface{ Name() string })
		if !ok || named.Name() != wantNames[index] {
			t.Fatalf("readiness check %d = %T/%q, want %q", index, check, readinessName(check), wantNames[index])
		}
	}
	if metricPools["0"] != clusters["0"] || metricPools["1"] != clusters["1"] {
		t.Fatalf("metric pools = %#v, want both opened writers", metricPools)
	}
	if len(metricTargets) != 8 || len(relayConfig.Targets) != 8 {
		t.Fatalf("metric/worker targets = %d/%d, want 8/8", len(metricTargets), len(relayConfig.Targets))
	}
	if repositoryObserver != metrics || relayConfig.Observer != metrics {
		t.Fatalf("observers = repository:%T relay:%T, want process metrics %p", repositoryObserver, relayConfig.Observer, metrics)
	}
	_, servedExpectedWorker := servedWorker.(relayRunnerFunc)
	if handlerMetrics != metrics || serverAddr != cfg.RelayHTTPAddr || !servedExpectedWorker || servedServer != server || serveTimeout != cfg.ShutdownTimeout {
		t.Fatalf("HTTP wiring = metrics:%p addr:%q worker:%T server:%T timeout:%s", handlerMetrics, serverAddr, servedWorker, servedServer, serveTimeout)
	}
}

func TestServeRelayStopsHTTPWhenWorkerExits(t *testing.T) {
	wantErr := errors.New("worker failed")
	serverStarted := make(chan struct{})
	serverStopped := make(chan struct{})
	shutdownCalls := 0
	server := &stubHTTPServer{
		listen: func() error {
			close(serverStarted)
			<-serverStopped
			return http.ErrServerClosed
		},
		shutdown: func(context.Context) error {
			shutdownCalls++
			close(serverStopped)
			return nil
		},
	}
	worker := relayRunnerFunc(func(context.Context) error {
		<-serverStarted
		return wantErr
	})

	err := serveRelayProcesses(context.Background(), worker, server, time.Second)
	if !errors.Is(err, wantErr) {
		t.Fatalf("serveRelayProcesses() error = %v, want worker failure", err)
	}
	if shutdownCalls != 1 {
		t.Fatalf("HTTP shutdown calls = %d, want 1", shutdownCalls)
	}
}

func TestServeRelayStopsWorkerWhenHTTPExits(t *testing.T) {
	wantErr := errors.New("listen failed")
	workerStarted := make(chan struct{})
	workerStopped := make(chan struct{})
	worker := relayRunnerFunc(func(ctx context.Context) error {
		close(workerStarted)
		<-ctx.Done()
		close(workerStopped)
		return nil
	})
	server := &stubHTTPServer{
		listen: func() error {
			<-workerStarted
			return wantErr
		},
		shutdown: func(context.Context) error { return nil },
	}

	err := serveRelayProcesses(context.Background(), worker, server, time.Second)
	if !errors.Is(err, wantErr) {
		t.Fatalf("serveRelayProcesses() error = %v, want HTTP failure", err)
	}
	select {
	case <-workerStopped:
	default:
		t.Fatal("Relay worker was not stopped after HTTP exited")
	}
}

func TestNewRelayHTTPServerUsesConfiguredAddressAndTimeouts(t *testing.T) {
	cfg := testConfig()
	cfg.RelayHTTPAddr = "127.0.0.1:9091"
	server := newRelayHTTPServer(cfg, http.NewServeMux())
	if server.Addr != cfg.RelayHTTPAddr || server.ReadHeaderTimeout != 5*time.Second || server.ReadTimeout != 15*time.Second || server.WriteTimeout != 30*time.Second || server.IdleTimeout != 60*time.Second {
		t.Fatalf("Relay HTTP server = %#v", server)
	}
}

func testConfig() config.Config {
	return config.Config{
		RelayHTTPAddr:       ":8081",
		RelayLeaseDuration:  45 * time.Second,
		RelayPollInterval:   2 * time.Second,
		RelayBatchSize:      75,
		RelayMaxRetries:     7,
		RelayInitialBackoff: 3 * time.Second,
		RelayMaxBackoff:     2 * time.Minute,
		ShutdownTimeout:     time.Second,
	}
}

func testDependencies() dependencies {
	clusters := map[string]*sql.DB{"0": {}, "1": {}}
	return dependencies{
		openClusters:  func(context.Context, config.Config) (map[string]*sql.DB, error) { return clusters, nil },
		closeClusters: func(map[string]*sql.DB) error { return nil },
		openKafka: func(context.Context, config.Config) (kafkaConnection, relay.Publisher, error) {
			return &fakeKafkaConnection{}, fakePublisher{}, nil
		},
		newMetrics: func(checks []observability.Readiness, pools map[string]*sql.DB, targets []routing.Route) *observability.RelayMetrics {
			return observability.NewRelayMetrics(checks, pools, targets)
		},
		newRepository: func(observer mysqlstore.Observer) relay.OutboxStore {
			return mysqlstore.NewRepository(mysqlstore.WithObserver(observer))
		},
		newRelay: func(relay.OutboxStore, relay.Publisher, relay.Config) relayRunner {
			return relayRunnerFunc(func(context.Context) error { return nil })
		},
		newHandler: observability.NewRelayHandler,
		newServer: func(config.Config, http.Handler) httpServer {
			stopped := make(chan struct{})
			return &stubHTTPServer{
				listen:   func() error { <-stopped; return http.ErrServerClosed },
				shutdown: func(context.Context) error { close(stopped); return nil },
			}
		},
		serve: serveRelayProcesses,
	}
}

type fakeKafkaConnection struct {
	readyErr   error
	readyCalls int
	closeCalls int
}

func (connection *fakeKafkaConnection) Ready(context.Context) error {
	connection.readyCalls++
	return connection.readyErr
}

func (connection *fakeKafkaConnection) Close() { connection.closeCalls++ }

type fakePublisher struct{}

func (fakePublisher) Publish(context.Context, string, string, domain.OutboxEvent) error { return nil }

type relayRunnerFunc func(context.Context) error

func (run relayRunnerFunc) Run(ctx context.Context) error { return run(ctx) }

type stubHTTPServer struct {
	listen   func() error
	shutdown func(context.Context) error
}

func (server *stubHTTPServer) ListenAndServe() error { return server.listen() }
func (server *stubHTTPServer) Shutdown(ctx context.Context) error {
	return server.shutdown(ctx)
}

func readinessName(check observability.Readiness) string {
	if named, ok := check.(interface{ Name() string }); ok {
		return named.Name()
	}
	return ""
}

type fakeOutboxStore struct{}

func (fakeOutboxStore) Claim(context.Context, routing.Route, time.Time, time.Time, int) ([]domain.OutboxEvent, error) {
	return nil, nil
}

func (fakeOutboxStore) MarkSent(context.Context, routing.Route, domain.OutboxEvent, time.Time) error {
	return nil
}

func (fakeOutboxStore) MarkFailed(context.Context, routing.Route, domain.OutboxEvent, uint16, time.Time, string, bool) error {
	return nil
}
