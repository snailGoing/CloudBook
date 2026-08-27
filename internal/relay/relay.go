// Package relay leases committed outbox events and publishes them to Kafka.
package relay

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"sync"
	"time"

	"github.com/snailGoing/CloudBook/internal/domain"
	"github.com/snailGoing/CloudBook/internal/routing"
)

const (
	stateChangedTopic = "bookshelf.state.changed.v1"
	auditTopic        = "bookshelf.audit.v1"

	// ErrorCodePublish is the stable, allowlisted category persisted for an
	// acknowledged Kafka publication failure. Raw broker errors are never saved.
	ErrorCodePublish = "KAFKA_PUBLISH_FAILED"
)

var topics = [...]string{stateChangedTopic, auditTopic}

// Clock supplies the current time so lease and backoff behavior can be tested
// deterministically.
type Clock interface {
	Now() time.Time
}

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now().UTC() }

// OutboxStore is the route-scoped committed-lease boundary provided by MySQL.
// Claim returns only after its transaction has committed, so Publish is never
// performed with a MySQL transaction or lock held.
type OutboxStore interface {
	Claim(context.Context, routing.Route, time.Time, time.Time, int) ([]domain.OutboxEvent, error)
	MarkSent(context.Context, routing.Route, domain.UUID, time.Time) error
	MarkFailed(context.Context, routing.Route, domain.UUID, uint16, time.Time, string, bool) error
}

// Publisher synchronously acknowledges a Kafka publication.
type Publisher interface {
	Publish(context.Context, string, string, domain.OutboxEvent) error
}

// Config bounds relay concurrency to the configured cluster/table targets.
// Jitter receives the exponential delay and returns a non-negative additional
// delay. The final retry delay is capped at MaxBackoff.
type Config struct {
	Targets        []routing.Route
	LeaseDuration  time.Duration
	PollInterval   time.Duration
	BatchSize      int
	MaxRetries     uint16
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
	Clock          Clock
	Jitter         func(time.Duration) time.Duration
}

// Relay polls fixed route targets with one worker per target.
type Relay struct {
	store     OutboxStore
	publisher Publisher
	config    Config
}

// New creates a bounded relay. Configuration errors are returned by Run or
// RunOnce so construction remains convenient for process wiring.
func New(store OutboxStore, publisher Publisher, config Config) *Relay {
	if config.LeaseDuration <= 0 {
		config.LeaseDuration = 30 * time.Second
	}
	if config.PollInterval <= 0 {
		config.PollInterval = time.Second
	}
	if config.BatchSize <= 0 {
		config.BatchSize = 100
	}
	if config.MaxRetries == 0 {
		config.MaxRetries = 5
	}
	if config.InitialBackoff <= 0 {
		config.InitialBackoff = time.Second
	}
	if config.MaxBackoff <= 0 || config.MaxBackoff < config.InitialBackoff {
		config.MaxBackoff = config.InitialBackoff
	}
	if config.Clock == nil {
		config.Clock = systemClock{}
	}
	return &Relay{store: store, publisher: publisher, config: config}
}

// Run starts exactly one polling worker for every configured route and exits
// cleanly when ctx is cancelled.
func (r *Relay) Run(ctx context.Context) error {
	if err := r.validate(); err != nil {
		return err
	}
	workerCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	errs := make(chan error, 1)
	var workers sync.WaitGroup
	for _, target := range r.config.Targets {
		workers.Add(1)
		go func(target routing.Route) {
			defer workers.Done()
			if err := r.runTarget(workerCtx, target); err != nil && workerCtx.Err() == nil {
				select {
				case errs <- err:
					cancel()
				case <-workerCtx.Done():
				}
			}
		}(target)
	}
	done := make(chan struct{})
	go func() {
		workers.Wait()
		close(done)
	}()

	select {
	case <-ctx.Done():
		<-done
		return nil
	case err := <-errs:
		<-done
		return err
	case <-done:
		return nil
	}
}

func (r *Relay) runTarget(ctx context.Context, target routing.Route) error {
	for {
		if err := ctx.Err(); err != nil {
			return nil
		}
		if err := r.runOnce(ctx, target); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		timer := time.NewTimer(r.config.PollInterval)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return nil
		case <-timer.C:
		}
	}
}

// RunOnce claims and processes one bounded batch for a configured target.
func (r *Relay) RunOnce(ctx context.Context, clusterID, outboxTable string) error {
	if err := r.validate(); err != nil {
		return err
	}
	for _, target := range r.config.Targets {
		if target.ClusterID == clusterID && target.OutboxTable == outboxTable {
			return r.runOnce(ctx, target)
		}
	}
	return fmt.Errorf("relay target %q/%q is not configured", clusterID, outboxTable)
}

func (r *Relay) runOnce(ctx context.Context, route routing.Route) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	now := r.config.Clock.Now().UTC()
	events, err := r.store.Claim(ctx, route, now, now.Add(r.config.LeaseDuration), r.config.BatchSize)
	if err != nil {
		return err
	}
	for _, event := range events {
		if err := ctx.Err(); err != nil {
			return err
		}
		key := strconv.FormatUint(event.UserID, 10)
		for _, topic := range topics {
			if err := r.publisher.Publish(ctx, topic, key, event); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				return r.markFailed(ctx, route, event)
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := r.store.MarkSent(ctx, route, event.EventID, r.config.Clock.Now().UTC()); err != nil {
			return err
		}
	}
	return nil
}

func (r *Relay) markFailed(ctx context.Context, route routing.Route, event domain.OutboxEvent) error {
	retryCount := event.RetryCount
	if retryCount < math.MaxUint16 {
		retryCount++
	}
	now := r.config.Clock.Now().UTC()
	return r.store.MarkFailed(ctx, route, event.EventID, retryCount, now.Add(r.retryDelay(retryCount)), ErrorCodePublish, retryCount >= r.config.MaxRetries)
}

func (r *Relay) retryDelay(retryCount uint16) time.Duration {
	delay := r.config.InitialBackoff
	for attempt := uint16(1); attempt < retryCount && delay < r.config.MaxBackoff; attempt++ {
		if delay > r.config.MaxBackoff/2 {
			delay = r.config.MaxBackoff
			break
		}
		delay *= 2
	}
	if delay > r.config.MaxBackoff {
		delay = r.config.MaxBackoff
	}
	if r.config.Jitter == nil || delay == r.config.MaxBackoff {
		return delay
	}
	jitter := r.config.Jitter(delay)
	if jitter <= 0 || jitter >= r.config.MaxBackoff-delay {
		if jitter >= r.config.MaxBackoff-delay {
			return r.config.MaxBackoff
		}
		return delay
	}
	return delay + jitter
}

func (r *Relay) validate() error {
	if r.store == nil {
		return fmt.Errorf("relay: nil outbox store")
	}
	if r.publisher == nil {
		return fmt.Errorf("relay: nil publisher")
	}
	if len(r.config.Targets) == 0 {
		return fmt.Errorf("relay: no configured targets")
	}
	seen := make(map[string]struct{}, len(r.config.Targets))
	for _, target := range r.config.Targets {
		if target.ClusterID == "" || target.OutboxTable == "" {
			return fmt.Errorf("relay: target requires cluster and outbox table")
		}
		key := target.ClusterID + "\x00" + target.OutboxTable
		if _, exists := seen[key]; exists {
			return fmt.Errorf("relay: duplicate target %q/%q", target.ClusterID, target.OutboxTable)
		}
		seen[key] = struct{}{}
	}
	return nil
}
