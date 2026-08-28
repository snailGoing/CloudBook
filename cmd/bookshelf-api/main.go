// Command bookshelf-api serves the bookshelf synchronization HTTP API.
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	redisclient "github.com/redis/go-redis/v9"

	"github.com/snailGoing/CloudBook/internal/config"
	"github.com/snailGoing/CloudBook/internal/domain"
	"github.com/snailGoing/CloudBook/internal/observability"
	"github.com/snailGoing/CloudBook/internal/routing"
	sessionredis "github.com/snailGoing/CloudBook/internal/session/redis"
	mysqlstore "github.com/snailGoing/CloudBook/internal/storage/mysql"
	shelfsync "github.com/snailGoing/CloudBook/internal/sync"
	"github.com/snailGoing/CloudBook/internal/transport/httpapi"
)

type apiSyncService interface {
	Pull(context.Context, domain.Identity, shelfsync.PullRequest) (domain.PullPage, error)
	Upload(context.Context, domain.Identity, domain.UploadRequest) (domain.UploadOutcome, error)
}

type redisConnection interface {
	observability.Readiness
	Close() error
}

type httpServer interface {
	ListenAndServe() error
	Shutdown(context.Context) error
}

type dependencies struct {
	openClusters  func(context.Context, config.Config) (map[string]*sql.DB, error)
	closeClusters func(map[string]*sql.DB) error
	openRedis     func(context.Context, config.Config) (redisConnection, shelfsync.SessionStore, error)
	newMetrics    func([]observability.Readiness, map[string]*sql.DB) *observability.Metrics
	newRepository func(mysqlstore.Observer) shelfsync.Repository
	newHandler    func(apiSyncService, httpapi.IdentityProvider, *observability.Metrics, bool) http.Handler
	newServer     func(config.Config, http.Handler) httpServer
	serve         func(context.Context, httpServer, time.Duration) error
}

type namedReadiness struct {
	name  string
	ready func(context.Context) error
}

func (check namedReadiness) Name() string                    { return check.name }
func (check namedReadiness) Ready(ctx context.Context) error { return check.ready(ctx) }

type redisResource struct{ *redisclient.Client }

func (resource redisResource) Ready(ctx context.Context) error {
	return resource.Ping(ctx).Err()
}

func main() {
	logger := observability.NewJSONLogger(os.Stderr, "bookshelf-api")
	slog.SetDefault(logger)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := execute(ctx)
	stop()
	if err != nil {
		observability.LogProcessFailure(logger, err)
		os.Exit(1)
	}
}

func execute(ctx context.Context) error {
	cfg, err := config.LoadAPI()
	if err != nil {
		return observability.CategorizeProcessError(observability.ProcessErrorConfig, err)
	}
	return run(ctx, cfg, productionDependencies())
}

func productionDependencies() dependencies {
	return dependencies{
		openClusters:  mysqlstore.OpenClusters,
		closeClusters: mysqlstore.CloseClusters,
		openRedis:     openRedis,
		newMetrics: func(checks []observability.Readiness, pools map[string]*sql.DB) *observability.Metrics {
			return observability.NewMetrics(observability.WithReadiness(checks...), observability.WithMySQLPools(pools))
		},
		newRepository: func(observer mysqlstore.Observer) shelfsync.Repository {
			return mysqlstore.NewRepository(mysqlstore.WithObserver(observer))
		},
		newHandler: func(service apiSyncService, identity httpapi.IdentityProvider, metrics *observability.Metrics, demoUIEnabled bool) http.Handler {
			return httpapi.NewHandler(service, identity, metrics, httpapi.WithDemoUI(demoUIEnabled))
		},
		newServer: func(cfg config.Config, handler http.Handler) httpServer {
			return newHTTPServer(cfg, handler)
		},
		serve: serveHTTP,
	}
}

func run(ctx context.Context, cfg config.Config, deps dependencies) (resultErr error) {
	clusters, err := deps.openClusters(ctx, cfg)
	if err != nil {
		return fmt.Errorf("open MySQL writers: %w", observability.CategorizeProcessError(observability.ProcessErrorMySQL, err))
	}
	defer func() {
		if err := deps.closeClusters(clusters); err != nil {
			resultErr = errors.Join(resultErr, fmt.Errorf("close MySQL writers: %w", observability.CategorizeProcessError(observability.ProcessErrorShutdown, err)))
		}
	}()

	redisConnection, sessions, err := deps.openRedis(ctx, cfg)
	if err != nil {
		return fmt.Errorf("open Redis: %w", observability.CategorizeProcessError(observability.ProcessErrorRedis, err))
	}
	defer func() {
		if err := redisConnection.Close(); err != nil {
			resultErr = errors.Join(resultErr, fmt.Errorf("close Redis: %w", observability.CategorizeProcessError(observability.ProcessErrorShutdown, err)))
		}
	}()

	router, err := routing.New(cfg.SlotMap, clusters)
	if err != nil {
		return fmt.Errorf("create router: %w", observability.CategorizeProcessError(observability.ProcessErrorRouting, err))
	}
	checks := []observability.Readiness{
		namedReadiness{name: "mysql-writer-0", ready: clusters["0"].PingContext},
		namedReadiness{name: "mysql-writer-1", ready: clusters["1"].PingContext},
		namedReadiness{name: "redis", ready: redisConnection.Ready},
	}
	metrics := deps.newMetrics(checks, clusters)
	repository := deps.newRepository(metrics)
	service := shelfsync.NewService(router, repository, sessions)
	identity := httpapi.NewIdentityProvider(cfg.TrustedHeaders)
	handler := deps.newHandler(service, identity, metrics, cfg.DemoUIEnabled)
	server := deps.newServer(cfg, handler)
	if err := deps.serve(ctx, server, cfg.ShutdownTimeout); err != nil {
		return fmt.Errorf("serve HTTP: %w", observability.CategorizeProcessError(observability.ProcessErrorHTTP, err))
	}
	return nil
}

func openRedis(ctx context.Context, cfg config.Config) (redisConnection, shelfsync.SessionStore, error) {
	client := redisclient.NewClient(&redisclient.Options{
		Addr:     cfg.RedisAddr,
		Username: cfg.RedisUsername,
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
	})
	resource := redisResource{Client: client}
	if err := resource.Ready(ctx); err != nil {
		_ = resource.Close()
		return nil, nil, err
	}
	return resource, sessionredis.New(client), nil
}

func newHTTPServer(cfg config.Config, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
}

func serveHTTP(ctx context.Context, server httpServer, shutdownTimeout time.Duration) error {
	serveErr := make(chan error, 1)
	go func() { serveErr <- server.ListenAndServe() }()

	select {
	case err := <-serveErr:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		shutdownErr := server.Shutdown(shutdownCtx)
		if shutdownErr != nil {
			return fmt.Errorf("shutdown HTTP server: %w", shutdownErr)
		}
		select {
		case serveResult := <-serveErr:
			if serveResult != nil && !errors.Is(serveResult, http.ErrServerClosed) {
				return serveResult
			}
			return nil
		case <-shutdownCtx.Done():
			return fmt.Errorf("wait for HTTP server shutdown: %w", shutdownCtx.Err())
		}
	}
}
