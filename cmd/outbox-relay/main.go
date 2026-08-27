// Command outbox-relay publishes committed bookshelf outbox events to Kafka.
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/snailGoing/CloudBook/internal/config"
	kafkamessaging "github.com/snailGoing/CloudBook/internal/messaging/kafka"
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

type dependencies struct {
	openClusters  func(context.Context, config.Config) (map[string]*sql.DB, error)
	closeClusters func(map[string]*sql.DB) error
	openKafka     func(config.Config) (kafkaConnection, relay.Publisher, error)
	newRelay      func(relay.OutboxStore, relay.Publisher, relay.Config) relayRunner
}

type kafkaResource struct{ client *kgo.Client }

func (resource kafkaResource) Ready(ctx context.Context) error { return resource.client.Ping(ctx) }
func (resource kafkaResource) Close()                          { resource.client.Close() }

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := execute(ctx)
	stop()
	if err != nil {
		log.Printf("outbox Relay stopped: %v", err)
		os.Exit(1)
	}
}

func execute(ctx context.Context) error {
	cfg, err := config.LoadRelay()
	if err != nil {
		return err
	}
	return run(ctx, cfg, productionDependencies())
}

func productionDependencies() dependencies {
	return dependencies{
		openClusters:  mysqlstore.OpenClusters,
		closeClusters: mysqlstore.CloseClusters,
		openKafka:     openKafka,
		newRelay: func(store relay.OutboxStore, publisher relay.Publisher, cfg relay.Config) relayRunner {
			return relay.New(store, publisher, cfg)
		},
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

	kafkaConnection, publisher, err := deps.openKafka(cfg)
	if err != nil {
		return fmt.Errorf("open Kafka: %w", err)
	}
	defer kafkaConnection.Close()
	if err := kafkaConnection.Ready(ctx); err != nil {
		return fmt.Errorf("check Kafka readiness: %w", err)
	}

	repository := mysqlstore.NewRepository()
	worker := deps.newRelay(repository, publisher, relay.Config{
		Targets:        relayTargets(clusters),
		LeaseDuration:  cfg.RelayLeaseDuration,
		PollInterval:   cfg.RelayPollInterval,
		BatchSize:      cfg.RelayBatchSize,
		MaxRetries:     cfg.RelayMaxRetries,
		InitialBackoff: cfg.RelayInitialBackoff,
		MaxBackoff:     cfg.RelayMaxBackoff,
	})
	if err := worker.Run(ctx); err != nil {
		return fmt.Errorf("run Relay: %w", err)
	}
	return nil
}

func openKafka(cfg config.Config) (kafkaConnection, relay.Publisher, error) {
	client, err := kafkamessaging.NewClient(cfg.KafkaBrokers)
	if err != nil {
		return nil, nil, err
	}
	return kafkaResource{client: client}, kafkamessaging.NewPublisher(client), nil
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
