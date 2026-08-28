// Command outbox-relay publishes committed bookshelf outbox events to Kafka.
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

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/snailGoing/CloudBook/internal/config"
	kafkamessaging "github.com/snailGoing/CloudBook/internal/messaging/kafka"
	"github.com/snailGoing/CloudBook/internal/observability"
	"github.com/snailGoing/CloudBook/internal/relay"
	"github.com/snailGoing/CloudBook/internal/routing"
	mysqlstore "github.com/snailGoing/CloudBook/internal/storage/mysql"
)

type kafkaConnection interface {
	Ready(context.Context) error
	Close()
}

type relayRunner interface {
	Run(context.Context) error
}

type httpServer interface {
	ListenAndServe() error
	Shutdown(context.Context) error
}

type dependencies struct {
	openClusters  func(context.Context, config.Config) (map[string]*sql.DB, error)
	closeClusters func(map[string]*sql.DB) error
	openKafka     func(context.Context, config.Config) (kafkaConnection, relay.Publisher, error)
	newMetrics    func([]observability.Readiness, map[string]*sql.DB, []routing.Route) *observability.RelayMetrics
	newRepository func(mysqlstore.Observer) relay.OutboxStore
	newRelay      func(relay.OutboxStore, relay.Publisher, relay.Config) relayRunner
	newHandler    func(*observability.RelayMetrics) http.Handler
	newServer     func(config.Config, http.Handler) httpServer
	serve         func(context.Context, relayRunner, httpServer, time.Duration) error
}

type namedReadiness struct {
	name  string
	ready func(context.Context) error
}

func (check namedReadiness) Name() string                    { return check.name }
func (check namedReadiness) Ready(ctx context.Context) error { return check.ready(ctx) }

type kafkaResource struct{ client *kgo.Client }

func (resource kafkaResource) Ready(ctx context.Context) error { return resource.client.Ping(ctx) }
func (resource kafkaResource) Close()                          { resource.client.Close() }

func main() {
	logger := observability.NewJSONLogger(os.Stderr, "outbox-relay")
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
	cfg, err := config.LoadRelay()
	if err != nil {
		return observability.CategorizeProcessError(observability.ProcessErrorConfig, err)
	}
	return run(ctx, cfg, productionDependencies())
}

func productionDependencies() dependencies {
	return dependencies{
		openClusters:  mysqlstore.OpenClusters,
		closeClusters: mysqlstore.CloseClusters,
		openKafka:     openKafka,
		newMetrics:    observability.NewRelayMetrics,
		newRepository: func(observer mysqlstore.Observer) relay.OutboxStore {
			return mysqlstore.NewRepository(mysqlstore.WithObserver(observer))
		},
		newRelay: func(store relay.OutboxStore, publisher relay.Publisher, cfg relay.Config) relayRunner {
			return relay.New(store, publisher, cfg)
		},
		newHandler: observability.NewRelayHandler,
		newServer: func(cfg config.Config, handler http.Handler) httpServer {
			return newRelayHTTPServer(cfg, handler)
		},
		serve: serveRelayProcesses,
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

	kafkaConnection, publisher, err := deps.openKafka(ctx, cfg)
	if err != nil {
		return fmt.Errorf("open Kafka: %w", observability.CategorizeProcessError(observability.ProcessErrorKafka, err))
	}
	defer kafkaConnection.Close()
	if err := kafkaConnection.Ready(ctx); err != nil {
		return fmt.Errorf("check Kafka readiness: %w", observability.CategorizeProcessError(observability.ProcessErrorKafka, err))
	}

	targets := relayTargets(clusters)
	checks := []observability.Readiness{
		namedReadiness{name: "mysql-writer-0", ready: clusters["0"].PingContext},
		namedReadiness{name: "mysql-writer-1", ready: clusters["1"].PingContext},
		namedReadiness{name: "kafka", ready: kafkaConnection.Ready},
	}
	metrics := deps.newMetrics(checks, clusters, targets)
	repository := deps.newRepository(metrics)
	worker := deps.newRelay(repository, publisher, relay.Config{
		Targets:        targets,
		LeaseDuration:  cfg.RelayLeaseDuration,
		PollInterval:   cfg.RelayPollInterval,
		BatchSize:      cfg.RelayBatchSize,
		MaxRetries:     cfg.RelayMaxRetries,
		InitialBackoff: cfg.RelayInitialBackoff,
		MaxBackoff:     cfg.RelayMaxBackoff,
		Observer:       metrics,
	})
	handler := deps.newHandler(metrics)
	server := deps.newServer(cfg, handler)
	if err := deps.serve(ctx, worker, server, cfg.ShutdownTimeout); err != nil {
		return fmt.Errorf("serve Relay: %w", observability.CategorizeProcessError(observability.ProcessErrorRelayRuntime, err))
	}
	return nil
}

func newRelayHTTPServer(cfg config.Config, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              cfg.RelayHTTPAddr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
}

func serveRelayProcesses(parent context.Context, worker relayRunner, server httpServer, shutdownTimeout time.Duration) error {
	if worker == nil || server == nil {
		return fmt.Errorf("Relay process dependencies are not configured")
	}
	if shutdownTimeout <= 0 {
		return fmt.Errorf("Relay shutdown timeout must be positive")
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	workerDone := make(chan error, 1)
	serverDone := make(chan error, 1)
	go func() { workerDone <- worker.Run(ctx) }()
	go func() { serverDone <- server.ListenAndServe() }()

	var resultErr error
	workerFinished := false
	serverFinished := false
	select {
	case err := <-workerDone:
		workerFinished = true
		resultErr = relayProcessError(err)
	case err := <-serverDone:
		serverFinished = true
		resultErr = relayProcessError(err)
	case <-parent.Done():
	}
	cancel()

	shutdownCtx, stopShutdown := context.WithTimeout(context.Background(), shutdownTimeout)
	defer stopShutdown()
	if !serverFinished {
		if err := server.Shutdown(shutdownCtx); err != nil && !errors.Is(err, context.Canceled) {
			resultErr = errors.Join(resultErr, fmt.Errorf("shutdown Relay HTTP server: %w", err))
		}
	}
	if !workerFinished {
		select {
		case err := <-workerDone:
			resultErr = errors.Join(resultErr, relayProcessError(err))
		case <-shutdownCtx.Done():
			resultErr = errors.Join(resultErr, fmt.Errorf("wait for Relay worker: %w", shutdownCtx.Err()))
		}
	}
	if !serverFinished {
		select {
		case err := <-serverDone:
			resultErr = errors.Join(resultErr, relayProcessError(err))
		case <-shutdownCtx.Done():
			resultErr = errors.Join(resultErr, fmt.Errorf("wait for Relay HTTP server: %w", shutdownCtx.Err()))
		}
	}
	return resultErr
}

func relayProcessError(err error) error {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func openKafka(ctx context.Context, cfg config.Config) (kafkaConnection, relay.Publisher, error) {
	client, err := kafkamessaging.NewClient(cfg.KafkaBrokers, cfg.KafkaPublishTimeout)
	if err != nil {
		return nil, nil, err
	}
	if err := kafkamessaging.EnsureTopics(ctx, client, kafkamessaging.TopicConfig{
		Partitions:        cfg.KafkaTopicPartitions,
		ReplicationFactor: cfg.KafkaTopicReplicationFactor,
		Retention:         cfg.KafkaTopicRetention,
	}); err != nil {
		client.Close()
		return nil, nil, err
	}
	return kafkaResource{client: client}, kafkamessaging.NewPublisher(client, cfg.KafkaPublishTimeout), nil
}

func relayTargets(clusters map[string]*sql.DB) []routing.Route {
	targets := make([]routing.Route, 0, 8)
	for _, clusterID := range []string{"0", "1"} {
		for tableID := 0; tableID < 4; tableID++ {
			targets = append(targets, routing.Route{
				ClusterID:   clusterID,
				Writer:      clusters[clusterID],
				OutboxTable: fmt.Sprintf("outbox_event_%02d", tableID),
			})
		}
	}
	return targets
}
