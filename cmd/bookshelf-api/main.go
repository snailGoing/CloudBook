// Command bookshelf-api serves the bookshelf synchronization HTTP API.
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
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
	newMetrics    func(...observability.Readiness) *observability.Metrics
	newHandler    func(apiSyncService, httpapi.IdentityProvider, *observability.Metrics) http.Handler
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
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := execute(ctx)
	stop()
	if err != nil {
		log.Printf("bookshelf API stopped: %v", err)
		os.Exit(1)
	}
}

func execute(ctx context.Context) error {
	cfg, err := config.LoadAPI()
	if err != nil {
		return err
	}
	return run(ctx, cfg, productionDependencies())
}

func productionDependencies() dependencies {
	return dependencies{
		openClusters:  mysqlstore.OpenClusters,
		closeClusters: mysqlstore.CloseClusters,
		openRedis:     openRedis,
		newMetrics: func(checks ...observability.Readiness) *observability.Metrics {
			return observability.NewMetrics(observability.WithReadiness(checks...))
		},
		newHandler: func(service apiSyncService, identity httpapi.IdentityProvider, metrics *observability.Metrics) http.Handler {
			return httpapi.NewHandler(service, identity, metrics)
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
		return fmt.Errorf("open MySQL writers: %w", err)
	}
	defer func() {
		if err := deps.closeClusters(clusters); err != nil {
			resultErr = errors.Join(resultErr, fmt.Errorf("close MySQL writers: %w", err))
		}
	}()

	redisConnection, sessions, err := deps.openRedis(ctx, cfg)
	if err != nil {
		return fmt.Errorf("open Redis: %w", err)
	}
	defer func() {
		if err := redisConnection.Close(); err != nil {
			resultErr = errors.Join(resultErr, fmt.Errorf("close Redis: %w", err))
		}
	}()

	router, err := routing.New(cfg.SlotMap, clusters)
	if err != nil {
		return fmt.Errorf("create router: %w", err)
	}
	repository := mysqlstore.NewRepository()
	service := shelfsync.NewService(router, repository, sessions)
	checks := []observability.Readiness{
		namedReadiness{name: "mysql-writer-0", ready: clusters["0"].PingContext},
		namedReadiness{name: "mysql-writer-1", ready: clusters["1"].PingContext},
		namedReadiness{name: "redis", ready: redisConnection.Ready},
	}
	metrics := deps.newMetrics(checks...)
	identity := httpapi.NewIdentityProvider(cfg.TrustedHeaders)
	handler := deps.newHandler(service, identity, metrics)
	server := deps.newServer(cfg, handler)
	if err := deps.serve(ctx, server, cfg.ShutdownTimeout); err != nil {
		return fmt.Errorf("serve HTTP: %w", err)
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
