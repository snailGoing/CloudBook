package relay_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/snailGoing/CloudBook/internal/domain"
	kafkamessaging "github.com/snailGoing/CloudBook/internal/messaging/kafka"
	"github.com/snailGoing/CloudBook/internal/relay"
	"github.com/snailGoing/CloudBook/internal/routing"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestRunOncePublishesBothTopicsInOrderBeforeMarkingSent(t *testing.T) {
	// Break caught: marking SENT after only the first topic acknowledgement, or
	// publishing topics/key in the wrong order.
	clock := fixedClock{now: time.Date(2026, 8, 27, 1, 2, 3, 0, time.UTC)}
	event := testEvent(7)
	store := &fakeStore{events: []domain.OutboxEvent{event}}
	publisher := &fakePublisher{store: store}
	r := relay.New(store, publisher, testConfig(clock))

	if err := r.RunOnce(context.Background(), "cluster-00", "outbox_event_00"); err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}
	if got, want := publisher.topics(), []string{"bookshelf.state.changed.v1", "bookshelf.audit.v1"}; !equalStrings(got, want) {
		t.Fatalf("published topics = %v, want %v", got, want)
	}
	for index, published := range publisher.published {
		if published.key != "7" {
			t.Fatalf("publish %d key = %q, want decimal user ID 7", index, published.key)
		}
		if published.event.EventID != event.EventID {
			t.Fatalf("publish %d event ID = %x, want %x", index, published.event.EventID, event.EventID)
		}
	}
	if got, want := store.sent, []domain.UUID{event.EventID}; !equalUUIDs(got, want) {
		t.Fatalf("sent events = %x, want %x", got, want)
	}
	if got, want := store.timeline, []string{"claim", "publish:bookshelf.state.changed.v1", "publish:bookshelf.audit.v1", "sent"}; !equalStrings(got, want) {
		t.Fatalf("boundary order = %v, want %v", got, want)
	}
}

func TestRunOnceProcessesEventsReturnedFromAnExpiredProcessingLease(t *testing.T) {
	// Break caught: adding relay-side status filtering that abandons events MySQL
	// has already reclaimed from an expired PROCESSING lease.
	clock := fixedClock{now: time.Date(2026, 8, 27, 1, 2, 3, 0, time.UTC)}
	event := testEvent(7)
	event.RetryCount = 2 // Models a previously leased event returned by Claim.
	store := &fakeStore{events: []domain.OutboxEvent{event}}
	publisher := &fakePublisher{store: store}
	r := relay.New(store, publisher, testConfig(clock))

	if err := r.RunOnce(context.Background(), "cluster-00", "outbox_event_00"); err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}
	if len(store.claims) != 1 {
		t.Fatalf("claim calls = %d, want 1", len(store.claims))
	}
	claim := store.claims[0]
	if !claim.now.Equal(clock.now) || !claim.leaseUntil.Equal(clock.now.Add(30*time.Second)) {
		t.Fatalf("claim lease = %#v, want now %s through %s", claim, clock.now, clock.now.Add(30*time.Second))
	}
	if got, want := publisher.topics(), []string{"bookshelf.state.changed.v1", "bookshelf.audit.v1"}; !equalStrings(got, want) {
		t.Fatalf("reclaimed event topics = %v, want %v", got, want)
	}
}

func TestRunOnceRetriesAfterPartialPublicationWithoutPublishingLaterTopics(t *testing.T) {
	// Break caught: continuing after a failed acknowledgement or persisting a
	// broker error instead of a bounded retry transition.
	clock := fixedClock{now: time.Date(2026, 8, 27, 1, 2, 3, 0, time.UTC)}
	store := &fakeStore{events: []domain.OutboxEvent{testEvent(7)}}
	publisher := &fakePublisher{store: store, failTopic: "bookshelf.audit.v1", err: errors.New("dial tcp kafka-01.internal:9092")}
	config := testConfig(clock)
	config.InitialBackoff = 2 * time.Second
	config.MaxBackoff = 10 * time.Second
	config.Jitter = func(time.Duration) time.Duration { return time.Second }
	r := relay.New(store, publisher, config)

	if err := r.RunOnce(context.Background(), "cluster-00", "outbox_event_00"); err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}
	if got, want := publisher.topics(), []string{"bookshelf.state.changed.v1", "bookshelf.audit.v1"}; !equalStrings(got, want) {
		t.Fatalf("published topics = %v, want %v", got, want)
	}
	if len(store.failed) != 1 {
		t.Fatalf("failed transitions = %d, want 1", len(store.failed))
	}
	got := store.failed[0]
	if got.retryCount != 1 || got.dead || !got.availableAt.Equal(clock.now.Add(3*time.Second)) || got.code != relay.ErrorCodePublish {
		t.Fatalf("failed transition = %#v, want retry 1 at %s with stable code %q", got, clock.now.Add(3*time.Second), relay.ErrorCodePublish)
	}
	if len(store.sent) != 0 {
		t.Fatalf("sent events = %x, want none", store.sent)
	}
}

func TestRunOnceDoesNotAttemptAuditAfterStateTopicFailure(t *testing.T) {
	// Break caught: publishing the audit topic after the first broker failure.
	clock := fixedClock{now: time.Date(2026, 8, 27, 1, 2, 3, 0, time.UTC)}
	event := testEvent(7)
	event.RetryCount = 2
	store := &fakeStore{events: []domain.OutboxEvent{event}}
	publisher := &fakePublisher{store: store, failTopic: "bookshelf.state.changed.v1", err: errors.New("unavailable")}
	config := testConfig(clock)
	config.MaxRetries = 3
	r := relay.New(store, publisher, config)

	if err := r.RunOnce(context.Background(), "cluster-00", "outbox_event_00"); err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}
	if got, want := publisher.topics(), []string{"bookshelf.state.changed.v1"}; !equalStrings(got, want) {
		t.Fatalf("published topics = %v, want %v", got, want)
	}
	if len(store.failed) != 1 || store.failed[0].retryCount != 3 || !store.failed[0].dead {
		t.Fatalf("failed transitions = %#v, want one terminal retry", store.failed)
	}
	if len(store.sent) != 0 {
		t.Fatalf("sent events = %x, want none", store.sent)
	}
}

func TestRunOnceClaimsOneEventAtATimeAndSettlesLaterEventAfterFailure(t *testing.T) {
	clock := fixedClock{now: time.Date(2026, 8, 27, 1, 2, 3, 0, time.UTC)}
	store := &fakeStore{events: []domain.OutboxEvent{testEvent(7), testEvent(8)}}
	publisher := &fakePublisher{store: store, failTopic: "bookshelf.state.changed.v1", err: errors.New("unavailable"), failOnce: true}
	config := testConfig(clock)
	config.BatchSize = 2
	r := relay.New(store, publisher, config)

	if err := r.RunOnce(context.Background(), "cluster-00", "outbox_event_00"); err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}
	if len(store.claims) != 2 || store.claims[0].limit != 1 || store.claims[1].limit != 1 {
		t.Fatalf("claims = %#v, want two single-event leases", store.claims)
	}
	if len(store.failed) != 1 || len(store.sent) != 1 || store.sent[0] != testEvent(8).EventID {
		t.Fatalf("settlements = failed %#v sent %x, want first failed and second sent", store.failed, store.sent)
	}
}

func TestRunOnceObservesPublicationOnlyAfterSentSettlement(t *testing.T) {
	clock := fixedClock{now: time.Date(2026, 8, 27, 1, 2, 3, 0, time.UTC)}
	event := testEvent(7)
	event.CreatedAt = clock.now.Add(-5 * time.Second)
	store := &fakeStore{events: []domain.OutboxEvent{event}}
	observer := &recordingRelayObserver{store: store}
	config := testConfig(clock)
	config.Observer = observer

	if err := relay.New(store, &fakePublisher{store: store}, config).RunOnce(context.Background(), "cluster-00", "outbox_event_00"); err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}
	if observer.observedBeforeSettlement {
		t.Fatal("publication metric was observed before the SENT transition succeeded")
	}
	if len(observer.publications) != 1 || observer.publications[0].cluster != "cluster-00" || observer.publications[0].table != "outbox_event_00" || observer.publications[0].latency != 5*time.Second {
		t.Fatalf("publication observations = %#v, want one 5s observation for configured target", observer.publications)
	}
}

func TestRunOnceObservesRetryAndDeadOnlyAfterFailedSettlement(t *testing.T) {
	tests := []struct {
		name       string
		retryCount uint16
		wantDead   bool
	}{
		{name: "retry", retryCount: 0},
		{name: "dead", retryCount: 2, wantDead: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clock := fixedClock{now: time.Date(2026, 8, 27, 1, 2, 3, 0, time.UTC)}
			event := testEvent(7)
			event.RetryCount = tt.retryCount
			store := &fakeStore{events: []domain.OutboxEvent{event}}
			observer := &recordingRelayObserver{store: store}
			config := testConfig(clock)
			config.MaxRetries = 3
			config.Observer = observer

			publisher := &fakePublisher{store: store, failTopic: "bookshelf.state.changed.v1", err: errors.New("unavailable")}
			if err := relay.New(store, publisher, config).RunOnce(context.Background(), "cluster-00", "outbox_event_00"); err != nil {
				t.Fatalf("RunOnce() error = %v", err)
			}
			if observer.observedBeforeSettlement {
				t.Fatal("retry metric was observed before the failed transition succeeded")
			}
			if len(observer.retries) != 1 || observer.retries[0].dead != tt.wantDead || observer.retries[0].cluster != "cluster-00" || observer.retries[0].table != "outbox_event_00" {
				t.Fatalf("retry observations = %#v, want one dead=%t observation", observer.retries, tt.wantDead)
			}
		})
	}
}

func TestPermanentPublisherTimeoutEventuallyMarksEventDead(t *testing.T) {
	clock := fixedClock{now: time.Date(2026, 8, 27, 1, 2, 3, 0, time.UTC)}
	store := &fakeStore{events: []domain.OutboxEvent{testEvent(7)}, requeueFailures: true}
	publisher := kafkamessaging.NewPublisher(neverReturningProducer{}, 10*time.Millisecond)
	config := testConfig(clock)
	config.BatchSize = 1
	config.MaxRetries = 3
	r := relay.New(store, publisher, config)

	for attempt := 0; attempt < 3; attempt++ {
		if err := r.RunOnce(context.Background(), "cluster-00", "outbox_event_00"); err != nil {
			t.Fatalf("RunOnce() attempt %d error = %v", attempt+1, err)
		}
	}
	if len(store.failed) != 3 || !store.failed[2].dead || store.failed[2].retryCount != 3 {
		t.Fatalf("failed transitions = %#v, want terminal retry 3", store.failed)
	}
}

func TestRunOnceCapsExponentialBackoffAndMarksDeadAtRetryLimit(t *testing.T) {
	// Break caught: unbounded/overflowing backoff or treating terminal attempts
	// as another pending retry.
	clock := fixedClock{now: time.Date(2026, 8, 27, 1, 2, 3, 0, time.UTC)}
	event := testEvent(7)
	event.RetryCount = 62
	store := &fakeStore{events: []domain.OutboxEvent{event}}
	publisher := &fakePublisher{store: store, failTopic: "bookshelf.state.changed.v1", err: errors.New("unavailable")}
	config := testConfig(clock)
	config.MaxRetries = 63
	config.InitialBackoff = 2 * time.Second
	config.MaxBackoff = 10 * time.Second
	config.Jitter = func(time.Duration) time.Duration { return 24 * time.Hour }
	r := relay.New(store, publisher, config)

	if err := r.RunOnce(context.Background(), "cluster-00", "outbox_event_00"); err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}
	if len(store.failed) != 1 {
		t.Fatalf("failed transitions = %d, want 1", len(store.failed))
	}
	got := store.failed[0]
	if got.retryCount != 63 || !got.dead || !got.availableAt.Equal(clock.now.Add(10*time.Second)) {
		t.Fatalf("failed transition = %#v, want retry 63, DEAD, and capped time %s", got, clock.now.Add(10*time.Second))
	}
}

func TestRunOnceDoesNotTransitionCancellationIntoRetry(t *testing.T) {
	// Break caught: converting shutdown cancellation into a retry/DEAD state.
	store := &fakeStore{events: []domain.OutboxEvent{testEvent(7)}}
	ctx, cancel := context.WithCancel(context.Background())
	publisher := &fakePublisher{store: store, publishHook: cancel, err: context.Canceled}
	r := relay.New(store, publisher, testConfig(fixedClock{now: time.Now().UTC()}))

	err := r.RunOnce(ctx, "cluster-00", "outbox_event_00")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("RunOnce() error = %v, want context cancellation", err)
	}
	if len(store.failed) != 0 || len(store.sent) != 0 {
		t.Fatalf("transitions after cancellation: failed=%#v sent=%#v, want none", store.failed, store.sent)
	}
}

func TestRunStartsExactlyOneWorkerPerConfiguredClusterTableAndStopsOnCancellation(t *testing.T) {
	// Break caught: omitting a target, spawning more than one worker per target,
	// or keeping workers alive after context cancellation.
	store := newBlockingStore(8)
	config := testConfig(fixedClock{now: time.Now().UTC()})
	config.Targets = nil
	for cluster := 0; cluster < 2; cluster++ {
		for table := 0; table < 4; table++ {
			config.Targets = append(config.Targets, routing.Route{ClusterID: fmt.Sprintf("cluster-%02d", cluster), OutboxTable: fmt.Sprintf("outbox_event_%02d", table)})
		}
	}
	r := relay.New(store, &fakePublisher{store: store.fakeStore}, config)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()

	started := make(map[string]struct{}, 8)
	for range 8 {
		started[<-store.started] = struct{}{}
	}
	if len(started) != 8 {
		t.Fatalf("worker targets = %v, want eight unique cluster/table pairs", started)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run() error = %v, want clean cancellation", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run() did not stop after cancellation")
	}
}

func TestRunRetriesTransientTargetFailureUntilCancellation(t *testing.T) {
	store := &flakyStore{retried: make(chan struct{})}
	config := testConfig(fixedClock{now: time.Now().UTC()})
	config.InitialBackoff = 5 * time.Millisecond
	config.MaxBackoff = 10 * time.Millisecond
	r := relay.New(store, &fakePublisher{store: &fakeStore{}}, config)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	select {
	case <-store.retried:
	case err := <-done:
		t.Fatalf("Run() exited on transient target error: %v", err)
	case <-time.After(time.Second):
		t.Fatal("Run() did not retry transient target error")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() cancellation error = %v", err)
	}
}

type fixedClock struct{ now time.Time }

func (c fixedClock) Now() time.Time { return c.now }

type published struct {
	topic string
	key   string
	event domain.OutboxEvent
}

type failedTransition struct {
	retryCount  uint16
	availableAt time.Time
	code        string
	dead        bool
}

type claimTransition struct {
	now        time.Time
	leaseUntil time.Time
	limit      int
}

type publicationObservation struct {
	cluster string
	table   string
	latency time.Duration
}

type retryObservation struct {
	cluster string
	table   string
	dead    bool
}

type recordingRelayObserver struct {
	store                    *fakeStore
	publications             []publicationObservation
	retries                  []retryObservation
	observedBeforeSettlement bool
}

func (observer *recordingRelayObserver) ObserveOutboxPublished(route routing.Route, latency time.Duration) {
	observer.store.mu.Lock()
	defer observer.store.mu.Unlock()
	if len(observer.store.sent) == 0 {
		observer.observedBeforeSettlement = true
	}
	observer.publications = append(observer.publications, publicationObservation{cluster: route.ClusterID, table: route.OutboxTable, latency: latency})
}

func (observer *recordingRelayObserver) ObserveOutboxRetry(route routing.Route, dead bool) {
	observer.store.mu.Lock()
	defer observer.store.mu.Unlock()
	if len(observer.store.failed) == 0 {
		observer.observedBeforeSettlement = true
	}
	observer.retries = append(observer.retries, retryObservation{cluster: route.ClusterID, table: route.OutboxTable, dead: dead})
}

type fakeStore struct {
	mu              sync.Mutex
	events          []domain.OutboxEvent
	sent            []domain.UUID
	failed          []failedTransition
	claims          []claimTransition
	timeline        []string
	claiming        bool
	requeueFailures bool
}

func (s *fakeStore) Claim(_ context.Context, _ routing.Route, now, leaseUntil time.Time, limit int) ([]domain.OutboxEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.claiming = true
	s.timeline = append(s.timeline, "claim")
	s.claims = append(s.claims, claimTransition{now: now, leaseUntil: leaseUntil, limit: limit})
	count := limit
	if count > len(s.events) {
		count = len(s.events)
	}
	events := append([]domain.OutboxEvent(nil), s.events[:count]...)
	s.events = append([]domain.OutboxEvent(nil), s.events[count:]...)
	s.claiming = false // Simulates the committed lease before the return boundary.
	return events, nil
}

func (s *fakeStore) MarkSent(_ context.Context, _ routing.Route, event domain.OutboxEvent, _ time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.timeline = append(s.timeline, "sent")
	s.sent = append(s.sent, event.EventID)
	return nil
}

func (s *fakeStore) MarkFailed(_ context.Context, _ routing.Route, event domain.OutboxEvent, retryCount uint16, availableAt time.Time, code string, dead bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failed = append(s.failed, failedTransition{retryCount: retryCount, availableAt: availableAt, code: code, dead: dead})
	if s.requeueFailures && !dead {
		event.RetryCount = retryCount
		s.events = append(s.events, event)
	}
	return nil
}

type fakePublisher struct {
	store       *fakeStore
	published   []published
	failTopic   string
	err         error
	publishHook func()
	failOnce    bool
}

func (p *fakePublisher) Publish(_ context.Context, topic, key string, event domain.OutboxEvent) error {
	p.store.mu.Lock()
	if p.store.claiming {
		p.store.mu.Unlock()
		return errors.New("publish called while claim transaction is active")
	}
	p.store.timeline = append(p.store.timeline, "publish:"+topic)
	p.published = append(p.published, published{topic: topic, key: key, event: event})
	p.store.mu.Unlock()
	if p.publishHook != nil {
		p.publishHook()
	}
	if topic == p.failTopic {
		if p.failOnce {
			p.failTopic = ""
		}
		return p.err
	}
	return nil
}

func (p *fakePublisher) topics() []string {
	got := make([]string, len(p.published))
	for i := range p.published {
		got[i] = p.published[i].topic
	}
	return got
}

type blockingStore struct {
	*fakeStore
	started chan string
}

type flakyStore struct {
	mu      sync.Mutex
	calls   int
	retried chan struct{}
}

func (s *flakyStore) Claim(ctx context.Context, _ routing.Route, _, _ time.Time, _ int) ([]domain.OutboxEvent, error) {
	s.mu.Lock()
	s.calls++
	calls := s.calls
	s.mu.Unlock()
	if calls == 1 {
		return nil, errors.New("temporary claim failure")
	}
	if calls == 2 {
		close(s.retried)
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func (*flakyStore) MarkSent(context.Context, routing.Route, domain.OutboxEvent, time.Time) error {
	return nil
}

func (*flakyStore) MarkFailed(context.Context, routing.Route, domain.OutboxEvent, uint16, time.Time, string, bool) error {
	return nil
}

func newBlockingStore(targets int) *blockingStore {
	return &blockingStore{fakeStore: &fakeStore{}, started: make(chan string, targets)}
}

func (s *blockingStore) Claim(ctx context.Context, route routing.Route, _, _ time.Time, _ int) ([]domain.OutboxEvent, error) {
	s.started <- route.ClusterID + "/" + route.OutboxTable
	<-ctx.Done()
	return nil, ctx.Err()
}

type neverReturningProducer struct{}

func (neverReturningProducer) ProduceSync(ctx context.Context, records ...*kgo.Record) kgo.ProduceResults {
	<-ctx.Done()
	return kgo.ProduceResults{{Record: records[0], Err: ctx.Err()}}
}

func testConfig(clock relay.Clock) relay.Config {
	return relay.Config{
		Targets:        []routing.Route{{ClusterID: "cluster-00", OutboxTable: "outbox_event_00"}},
		LeaseDuration:  30 * time.Second,
		PollInterval:   time.Hour,
		BatchSize:      1,
		MaxRetries:     3,
		InitialBackoff: time.Second,
		MaxBackoff:     time.Minute,
		Clock:          clock,
	}
}

func testEvent(userID uint64) domain.OutboxEvent {
	return domain.OutboxEvent{EventID: domain.UUID{byte(userID), 2, 3}, ClaimToken: domain.UUID{9, byte(userID)}, UserID: userID, Payload: []byte(`{"cache_version":"9"}`)}
}

func equalStrings(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

func equalUUIDs(got, want []domain.UUID) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}
