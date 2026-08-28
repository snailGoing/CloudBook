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
	MarkSent(context.Context, routing.Route, domain.OutboxEvent, time.Time) error
	MarkFailed(context.Context, routing.Route, domain.OutboxEvent, uint16, time.Time, string, bool) error
}

// Publisher synchronously acknowledges a Kafka publication.
type Publisher interface {
	Publish(context.Context, string, string, domain.OutboxEvent) error
}

// Observer receives signals only after the matching Outbox settlement has
// completed successfully.
type Observer interface {
	ObserveOutboxPublished(routing.Route, time.Duration)
	ObserveOutboxRetry(routing.Route, bool)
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
	Observer       Observer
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
	var workers sync.WaitGroup
	for _, target := range r.config.Targets {
		workers.Add(1)
		go func(target routing.Route) {
			defer workers.Done()
			_ = r.runTarget(ctx, target)
		}(target)
	}
	workers.Wait()
	return nil
}

func (r *Relay) runTarget(ctx context.Context, target routing.Route) error {
	var consecutiveFailures uint16
	for {
		if err := ctx.Err(); err != nil {
			return nil
		}
		if err := r.runOnce(ctx, target); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if consecutiveFailures < math.MaxUint16 {
				consecutiveFailures++
			}
			if !waitFor(ctx, r.retryDelay(consecutiveFailures)) {
				return nil
			}
			continue
		}
		consecutiveFailures = 0
		if !waitFor(ctx, r.config.PollInterval) {
			return nil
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
	for processed := 0; processed < r.config.BatchSize; processed++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		now := r.config.Clock.Now().UTC()
		events, err := r.store.Claim(ctx, route, now, now.Add(r.config.LeaseDuration), 1)
		if err != nil {
			return err
		}
		if len(events) == 0 {
			return nil
		}
		if len(events) != 1 {
			return fmt.Errorf("relay claim returned %d events, want at most 1", len(events))
		}
		event := events[0]
		key := strconv.FormatUint(event.UserID, 10)
		publishFailed := false
		for _, topic := range topics {
			if err := r.publisher.Publish(ctx, topic, key, event); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if err := r.markFailed(ctx, route, event); err != nil {
					return err
				}
				publishFailed = true
				break
			}
		}
		if publishFailed {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		publishedAt := r.config.Clock.Now().UTC()
		if err := r.store.MarkSent(ctx, route, event, publishedAt); err != nil {
			return err
		}
		if r.config.Observer != nil {
			r.config.Observer.ObserveOutboxPublished(route, publishedAt.Sub(event.CreatedAt))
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
	dead := retryCount >= r.config.MaxRetries
	if err := r.store.MarkFailed(ctx, route, event, retryCount, now.Add(r.retryDelay(retryCount)), ErrorCodePublish, dead); err != nil {
		return err
	}
	if r.config.Observer != nil {
		r.config.Observer.ObserveOutboxRetry(route, dead)
	}
	return nil
}

func waitFor(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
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
