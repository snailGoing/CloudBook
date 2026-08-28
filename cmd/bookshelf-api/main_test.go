package main

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"

	"github.com/snailGoing/CloudBook/internal/config"
	"github.com/snailGoing/CloudBook/internal/domain"
	"github.com/snailGoing/CloudBook/internal/observability"
	mysqlstore "github.com/snailGoing/CloudBook/internal/storage/mysql"
	shelfsync "github.com/snailGoing/CloudBook/internal/sync"
	"github.com/snailGoing/CloudBook/internal/transport/httpapi"
)

func TestRunClosesClustersWhenRedisStartupFails(t *testing.T) {
	wantErr := errors.New("redis unavailable")
	closedClusters := 0
	deps := testDependencies()
	deps.closeClusters = func(map[string]*sql.DB) error {
		closedClusters++
		return nil
	}
	deps.openRedis = func(context.Context, config.Config) (redisConnection, shelfsync.SessionStore, error) {
		return nil, nil, wantErr
	}

	err := run(context.Background(), testConfig(), deps)
	if !errors.Is(err, wantErr) {
		t.Fatalf("run() error = %v, want %v", err, wantErr)
	}
	if got := observability.ProcessErrorCodeOf(err); got != observability.ProcessErrorRedis {
		t.Fatalf("run() error category = %q, want %q", got, observability.ProcessErrorRedis)
	}
	if closedClusters != 1 {
		t.Fatalf("cluster close calls = %d, want 1", closedClusters)
	}
}

func TestRunWiresExactReadinessAndFailClosedIdentity(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	writers := make(map[string]*sql.DB, 2)
	mocks := make([]sqlmock.Sqlmock, 0, 2)
	for _, clusterID := range []string{"0", "1"} {
		db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		mock.ExpectPing()
		writers[clusterID] = db
		mocks = append(mocks, mock)
	}
	redis := &fakeRedisConnection{}
	var checks []observability.Readiness
	var metricPools map[string]*sql.DB
	var repositoryObserver mysqlstore.Observer
	var wiredMetrics *observability.Metrics
	var identity httpapi.IdentityProvider
	var demoUIEnabled bool
	started := make(chan struct{})
	deps := testDependencies()
	deps.openClusters = func(context.Context, config.Config) (map[string]*sql.DB, error) {
		return writers, nil
	}
	deps.openRedis = func(context.Context, config.Config) (redisConnection, shelfsync.SessionStore, error) {
		return redis, fakeSessions{}, nil
	}
	deps.newMetrics = func(got []observability.Readiness, pools map[string]*sql.DB) *observability.Metrics {
		checks = append(checks, got...)
		metricPools = pools
		wiredMetrics = observability.NewMetrics()
		return wiredMetrics
	}
	deps.newRepository = func(observer mysqlstore.Observer) shelfsync.Repository {
		repositoryObserver = observer
		return mysqlstore.NewRepository()
	}
	deps.newHandler = func(_ apiSyncService, got httpapi.IdentityProvider, _ *observability.Metrics, gotDemoUIEnabled bool) http.Handler {
		identity = got
		demoUIEnabled = gotDemoUIEnabled
		return http.NewServeMux()
	}
	deps.serve = func(ctx context.Context, _ httpServer, _ time.Duration) error {
		close(started)
		<-ctx.Done()
		return nil
	}

	done := make(chan error, 1)
	go func() { done <- run(ctx, testConfig(), deps) }()
	<-started
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("run() error = %v", err)
	}

	wantNames := []string{"mysql-writer-0", "mysql-writer-1", "redis"}
	if len(checks) != len(wantNames) {
		t.Fatalf("readiness check count = %d, want %d", len(checks), len(wantNames))
	}
	for index, check := range checks {
		named, ok := check.(interface{ Name() string })
		if !ok || named.Name() != wantNames[index] {
			t.Fatalf("readiness check %d = %T/%q, want %q", index, check, readinessName(check), wantNames[index])
		}
		if err := check.Ready(context.Background()); err != nil {
			t.Fatalf("readiness check %q error = %v", wantNames[index], err)
		}
	}
	for index, mock := range mocks {
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Fatalf("writer %d readiness: %v", index, err)
		}
	}
	if metricPools["0"] != writers["0"] || metricPools["1"] != writers["1"] {
		t.Fatalf("metric pools = %#v, want both opened writers", metricPools)
	}
	if repositoryObserver != wiredMetrics {
		t.Fatalf("repository observer = %T, want process metrics %p", repositoryObserver, wiredMetrics)
	}
	if redis.readyCalls != 1 {
		t.Fatalf("Redis readiness calls = %d, want 1", redis.readyCalls)
	}
	request, err := http.NewRequest(http.MethodGet, "/api/v1/shelf/list", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("X-User-ID", "42")
	request.Header.Set("X-Device-ID", "123e4567-e89b-12d3-a456-426614174000")
	if _, err := identity.Identity(request); !errors.Is(err, httpapi.ErrMissingIdentity) {
		t.Fatalf("production identity error = %v, want missing identity", err)
	}
	if redis.closeCalls != 1 {
		t.Fatalf("Redis close calls = %d, want 1", redis.closeCalls)
	}
	if !demoUIEnabled {
		t.Fatal("demo UI enabled = false, want configured true passed to handler")
	}
}

func TestRunClosesResourcesOnceAfterServeFailure(t *testing.T) {
	wantErr := errors.New("listen failed")
	closedClusters := 0
	redis := &fakeRedisConnection{}
	deps := testDependencies()
	deps.closeClusters = func(map[string]*sql.DB) error {
		closedClusters++
		return nil
	}
	deps.openRedis = func(context.Context, config.Config) (redisConnection, shelfsync.SessionStore, error) {
		return redis, fakeSessions{}, nil
	}
	deps.serve = func(context.Context, httpServer, time.Duration) error { return wantErr }

	err := run(context.Background(), testConfig(), deps)
	if !errors.Is(err, wantErr) {
		t.Fatalf("run() error = %v, want %v", err, wantErr)
	}
	if closedClusters != 1 || redis.closeCalls != 1 {
		t.Fatalf("cleanup calls = clusters:%d redis:%d, want 1 each", closedClusters, redis.closeCalls)
	}
}

func TestNewHTTPServerUsesExactTimeouts(t *testing.T) {
	cfg := testConfig()
	cfg.HTTPAddr = "127.0.0.1:9090"
	server := newHTTPServer(cfg, http.NewServeMux())
	if server.Addr != cfg.HTTPAddr || server.ReadHeaderTimeout != 5*time.Second || server.ReadTimeout != 15*time.Second || server.WriteTimeout != 30*time.Second || server.IdleTimeout != 60*time.Second {
		t.Fatalf("HTTP server = %#v", server)
	}
}

func TestServeHTTPShutsDownWithBoundedContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	server := newFakeHTTPServer()
	done := make(chan error, 1)
	go func() { done <- serveHTTP(ctx, server, 75*time.Millisecond) }()
	<-server.started
	cancelledAt := time.Now()
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("serveHTTP() error = %v", err)
	}
	if server.shutdownCalls != 1 {
		t.Fatalf("Shutdown calls = %d, want 1", server.shutdownCalls)
	}
	if server.shutdownDeadline.IsZero() || server.shutdownDeadline.Before(cancelledAt) || server.shutdownDeadline.After(cancelledAt.Add(150*time.Millisecond)) {
		t.Fatalf("shutdown deadline = %v, want bounded from cancellation", server.shutdownDeadline)
	}
}

func TestServeHTTPDoesNotWaitPastShutdownTimeout(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	server := &stalledHTTPServer{started: make(chan struct{}), release: make(chan struct{})}
	t.Cleanup(func() { close(server.release) })
	done := make(chan error, 1)
	go func() { done <- serveHTTP(ctx, server, 20*time.Millisecond) }()
	<-server.started
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("serveHTTP() error = %v, want deadline exceeded", err)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("serveHTTP() waited past the shutdown bound")
	}
}

func readinessName(check observability.Readiness) string {
	if named, ok := check.(interface{ Name() string }); ok {
		return named.Name()
	}
	return ""
}

func testConfig() config.Config {
	var slots [256]string
	for index := range slots {
		slots[index] = string(rune('0' + index%2))
	}
	return config.Config{HTTPAddr: ":0", SlotMap: slots, ShutdownTimeout: time.Second, DemoUIEnabled: true}
}

func testDependencies() dependencies {
	clusters := map[string]*sql.DB{"0": {}, "1": {}}
	return dependencies{
		openClusters:  func(context.Context, config.Config) (map[string]*sql.DB, error) { return clusters, nil },
		closeClusters: func(map[string]*sql.DB) error { return nil },
		openRedis: func(context.Context, config.Config) (redisConnection, shelfsync.SessionStore, error) {
			return &fakeRedisConnection{}, fakeSessions{}, nil
		},
		newMetrics: func(checks []observability.Readiness, pools map[string]*sql.DB) *observability.Metrics {
			return observability.NewMetrics(observability.WithReadiness(checks...), observability.WithMySQLPools(pools))
		},
		newRepository: func(observer mysqlstore.Observer) shelfsync.Repository {
			return mysqlstore.NewRepository(mysqlstore.WithObserver(observer))
		},
		newHandler: func(service apiSyncService, identity httpapi.IdentityProvider, metrics *observability.Metrics, demoUIEnabled bool) http.Handler {
			return httpapi.NewHandler(service, identity, metrics, httpapi.WithDemoUI(demoUIEnabled))
		},
		newServer: func(config.Config, http.Handler) httpServer { return newFakeHTTPServer() },
		serve:     func(context.Context, httpServer, time.Duration) error { return nil },
	}
}

type fakeRedisConnection struct {
	readyCalls int
	closeCalls int
}

func (connection *fakeRedisConnection) Ready(context.Context) error {
	connection.readyCalls++
	return nil
}
func (connection *fakeRedisConnection) Close() error {
	connection.closeCalls++
	return nil
}

type fakeSessions struct{}

func (fakeSessions) Create(context.Context, domain.Identity, domain.PullProjection, int) (domain.PullPage, error) {
	return domain.PullPage{}, nil
}

func (fakeSessions) Next(context.Context, domain.Identity, string, int) (domain.PullPage, error) {
	return domain.PullPage{}, nil
}

type fakeHTTPServer struct {
	started          chan struct{}
	stopped          chan struct{}
	shutdownCalls    int
	shutdownDeadline time.Time
}

func newFakeHTTPServer() *fakeHTTPServer {
	return &fakeHTTPServer{started: make(chan struct{}), stopped: make(chan struct{})}
}

func (server *fakeHTTPServer) ListenAndServe() error {
	close(server.started)
	<-server.stopped
	return http.ErrServerClosed
}

func (server *fakeHTTPServer) Shutdown(ctx context.Context) error {
	server.shutdownCalls++
	server.shutdownDeadline, _ = ctx.Deadline()
	close(server.stopped)
	return nil
}

type stalledHTTPServer struct {
	started chan struct{}
	release chan struct{}
}

func (server *stalledHTTPServer) ListenAndServe() error {
	close(server.started)
	<-server.release
	return http.ErrServerClosed
}

func (*stalledHTTPServer) Shutdown(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}
