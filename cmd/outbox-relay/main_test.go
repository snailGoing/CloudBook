package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/snailGoing/CloudBook/internal/config"
	"github.com/snailGoing/CloudBook/internal/domain"
	"github.com/snailGoing/CloudBook/internal/relay"
	"github.com/snailGoing/CloudBook/internal/routing"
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
	deps.openKafka = func(config.Config) (kafkaConnection, relay.Publisher, error) {
		return kafka, fakePublisher{}, nil
	}

	err := run(context.Background(), testConfig(), deps)
	if !errors.Is(err, wantErr) {
		t.Fatalf("run() error = %v, want %v", err, wantErr)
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
	deps.openKafka = func(config.Config) (kafkaConnection, relay.Publisher, error) {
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
	deps.openKafka = func(config.Config) (kafkaConnection, relay.Publisher, error) {
		return kafka, fakePublisher{}, nil
	}
	deps.newRelay = func(relay.OutboxStore, relay.Publisher, relay.Config) relayRunner {
		return relayRunnerFunc(func(context.Context) error { return wantErr })
	}

	err := run(context.Background(), testConfig(), deps)
	if !errors.Is(err, wantErr) {
		t.Fatalf("run() error = %v, want %v", err, wantErr)
	}
	if kafka.closeCalls != 1 || closedClusters != 1 {
		t.Fatalf("cleanup calls = Kafka:%d clusters:%d, want 1 each", kafka.closeCalls, closedClusters)
	}
}

func testConfig() config.Config {
	return config.Config{
		RelayLeaseDuration:  45 * time.Second,
		RelayPollInterval:   2 * time.Second,
		RelayBatchSize:      75,
		RelayMaxRetries:     7,
		RelayInitialBackoff: 3 * time.Second,
		RelayMaxBackoff:     2 * time.Minute,
	}
}

func testDependencies() dependencies {
	clusters := map[string]*sql.DB{"0": {}, "1": {}}
	return dependencies{
		openClusters:  func(context.Context, config.Config) (map[string]*sql.DB, error) { return clusters, nil },
		closeClusters: func(map[string]*sql.DB) error { return nil },
		openKafka: func(config.Config) (kafkaConnection, relay.Publisher, error) {
			return &fakeKafkaConnection{}, fakePublisher{}, nil
		},
		newRelay: func(relay.OutboxStore, relay.Publisher, relay.Config) relayRunner {
			return relayRunnerFunc(func(context.Context) error { return nil })
		},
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

type fakeOutboxStore struct{}

func (fakeOutboxStore) Claim(context.Context, routing.Route, time.Time, time.Time, int) ([]domain.OutboxEvent, error) {
	return nil, nil
}

func (fakeOutboxStore) MarkSent(context.Context, routing.Route, domain.UUID, time.Time) error {
	return nil
}

func (fakeOutboxStore) MarkFailed(context.Context, routing.Route, domain.UUID, uint16, time.Time, string, bool) error {
	return nil
}
