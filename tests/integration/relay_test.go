//go:build integration

package integration_test

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/snailGoing/CloudBook/internal/domain"
	"github.com/snailGoing/CloudBook/internal/routing"
	mysqlstore "github.com/snailGoing/CloudBook/internal/storage/mysql"
	"github.com/twmb/franz-go/pkg/kgo"
)

var relayTopics = []string{"bookshelf.state.changed.v1", "bookshelf.audit.v1"}

func TestRealMySQLOutboxLeaseCompetitionPreservesNewestOwnership(t *testing.T) {
	userID := uniqueUserID()
	cleanupUser(t, userID)
	route := testRoute(t, userID)
	repository := mysqlstore.NewRepository()
	availableAt := time.Now().UTC().Add(24 * time.Hour).Truncate(time.Millisecond)
	eventID := insertPendingRelayEvent(t, route, userID, 1, availableAt)
	claimNow := availableAt.Add(24 * time.Hour)
	leaseUntil := claimNow.Add(time.Minute)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	type claimResult struct {
		events []domain.OutboxEvent
		err    error
	}
	start := make(chan struct{})
	results := make(chan claimResult, 2)
	for range 2 {
		go func() {
			<-start
			events, err := repository.Claim(ctx, route, claimNow, leaseUntil, 1)
			results <- claimResult{events: events, err: err}
		}()
	}
	close(start)

	claimed := make([]domain.OutboxEvent, 0, 1)
	for range 2 {
		result := <-results
		if result.err != nil {
			t.Fatalf("concurrent Claim() error = %v", result.err)
		}
		if len(result.events) > 1 {
			t.Fatalf("concurrent Claim() returned %d events, want at most 1", len(result.events))
		}
		claimed = append(claimed, result.events...)
	}
	if len(claimed) != 1 {
		t.Fatalf("events claimed by two workers = %d, want exactly 1", len(claimed))
	}
	if claimed[0].EventID != eventID {
		t.Fatalf("claimed event ID = %x, want %x", claimed[0].EventID, eventID)
	}
	if claimed[0].ClaimToken == (domain.UUID{}) {
		t.Fatal("first Claim() returned a zero ownership token")
	}

	reclaimNow := leaseUntil.Add(time.Millisecond)
	reclaimed, err := repository.Claim(ctx, route, reclaimNow, reclaimNow.Add(time.Minute), 1)
	if err != nil {
		t.Fatalf("Claim(after lease expiry) error = %v", err)
	}
	if len(reclaimed) != 1 || reclaimed[0].EventID != eventID {
		t.Fatalf("Claim(after lease expiry) = %#v, want event %x", reclaimed, eventID)
	}
	if reclaimed[0].ClaimToken == (domain.UUID{}) || reclaimed[0].ClaimToken == claimed[0].ClaimToken {
		t.Fatalf("reclaimed token = %x, want a new nonzero token", reclaimed[0].ClaimToken)
	}
	if err := repository.MarkSent(ctx, route, claimed[0], reclaimNow); err == nil || !strings.Contains(err.Error(), "ownership lost") {
		t.Fatalf("MarkSent(old owner) error = %v, want ownership loss", err)
	}
	if err := repository.MarkSent(ctx, route, reclaimed[0], reclaimNow); err != nil {
		t.Fatalf("MarkSent(new owner) error = %v", err)
	}
}

func TestRealMySQLOutboxClaimsOldestPendingVersionFirst(t *testing.T) {
	userID := uniqueUserID()
	cleanupUser(t, userID)
	route := testRoute(t, userID)
	repository := mysqlstore.NewRepository()
	availableAt := time.Now().UTC().Add(24 * time.Hour).Truncate(time.Millisecond)
	insertPendingRelayEvent(t, route, userID, 1, availableAt)
	insertPendingRelayEvent(t, route, userID, 2, availableAt)
	claimNow := availableAt.Add(24 * time.Hour)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	first, err := repository.Claim(ctx, route, claimNow, claimNow.Add(time.Minute), 32)
	if err != nil {
		t.Fatalf("first Claim() error = %v", err)
	}
	if len(first) != 1 || first[0].CacheVersion != 1 {
		t.Fatalf("first Claim() versions = %v, want only version 1", outboxVersions(first))
	}
	if err := repository.MarkSent(ctx, route, first[0], claimNow); err != nil {
		t.Fatalf("MarkSent(version 1) error = %v", err)
	}

	second, err := repository.Claim(ctx, route, claimNow, claimNow.Add(time.Minute), 32)
	if err != nil {
		t.Fatalf("second Claim() error = %v", err)
	}
	if len(second) != 1 || second[0].CacheVersion != 2 {
		t.Fatalf("second Claim() versions = %v, want only version 2", outboxVersions(second))
	}
	if err := repository.MarkSent(ctx, route, second[0], claimNow); err != nil {
		t.Fatalf("MarkSent(version 2) error = %v", err)
	}
}

func insertPendingRelayEvent(t *testing.T, route routing.Route, userID, cacheVersion uint64, availableAt time.Time) domain.UUID {
	t.Helper()
	var eventID domain.UUID
	copy(eventID[:], uuidBytes(t, uniqueUUID()))
	deviceID := uuidBytes(t, testDeviceID)
	payload := `{"cache_version":"` + strconv.FormatUint(cacheVersion, 10) + `","changes":[]}`
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := route.Writer.ExecContext(ctx, `INSERT INTO `+route.OutboxTable+`
		(event_id,slot_id,user_id,cache_ver,trace_id,source_device_id,payload,status,retry_count,available_at,created_at)
		VALUES (?,?,?,?,?,?,?,?,?,?,?)`,
		eventID[:], route.SlotID, userID, cacheVersion, eventID[:], deviceID, payload, 0, 0, availableAt, availableAt.Add(-time.Minute))
	if err != nil {
		t.Fatalf("insert PENDING Outbox version %d: %v", cacheVersion, err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		if _, err := route.Writer.ExecContext(cleanupCtx, `DELETE FROM `+route.OutboxTable+` WHERE event_id=?`, eventID[:]); err != nil {
			t.Errorf("cleanup Outbox event %x: %v", eventID, err)
		}
	})
	return eventID
}

func outboxVersions(events []domain.OutboxEvent) []uint64 {
	versions := make([]uint64, len(events))
	for index := range events {
		versions[index] = events[index].CacheVersion
	}
	return versions
}

func TestRelayPublishesCommittedRedactedEventToBothKafkaTopics(t *testing.T) {
	client := newAPIClient(t)
	consumer := newKafkaConsumer(t, relayTopics...)

	item := addOperation(6001)
	item.BookName = "SECRET-INTEGRATION-BOOK"
	item.Author = "SECRET-INTEGRATION-AUTHOR"
	status, response := client.upload(0, item)
	assertStatus(t, status, http.StatusOK, response)
	assertApplied(t, response, 1)

	route := testRoute(t, client.userID)
	var eventIDHex string
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := route.Writer.QueryRowContext(ctx, `SELECT HEX(event_id) FROM `+route.OutboxTable+` WHERE slot_id=? AND user_id=? AND cache_ver=1`, route.SlotID, client.userID).Scan(&eventIDHex); err != nil {
		t.Fatalf("read committed Outbox event ID: %v", err)
	}

	records := consumeMatchingUser(t, consumer, client.userID, relayTopics, 30*time.Second)
	var firstEventID string
	for topic, record := range records {
		eventID := headerHex(record, "event_id")
		if eventID == "" || !strings.EqualFold(eventID, eventIDHex) {
			t.Fatalf("topic %s event_id = %q, want committed Outbox ID %q", topic, eventID, eventIDHex)
		}
		if firstEventID == "" {
			firstEventID = eventID
		} else if eventID != firstEventID {
			t.Fatalf("Kafka topics used different event IDs %q and %q", firstEventID, eventID)
		}
		if string(record.Key) != strconv.FormatUint(client.userID, 10) {
			t.Fatalf("topic %s key = %q, want decimal user ID %d", topic, record.Key, client.userID)
		}
		assertRedactedPayload(t, record.Value, 1, 6001)
	}

	deadline := time.Now().Add(10 * time.Second)
	for {
		var status uint8
		if err := route.Writer.QueryRowContext(context.Background(), `SELECT status FROM `+route.OutboxTable+` WHERE event_id=UNHEX(?)`, eventIDHex).Scan(&status); err == nil && status == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Outbox event %s did not reach SENT", eventIDHex)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func newKafkaConsumer(t testing.TB, topics ...string) *kgo.Client {
	t.Helper()
	client, err := kgo.NewClient(
		kgo.SeedBrokers(integrationEnvironment().kafkaBrokers...),
		kgo.ConsumerGroup("bookshelf-integration-"+uniqueUUID()),
		kgo.ConsumeTopics(topics...),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchMaxWait(250*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("create Kafka consumer: %v", err)
	}
	t.Cleanup(client.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := client.Ping(ctx); err != nil {
		t.Fatalf("ping Kafka: %v", err)
	}
	return client
}

func consumeMatchingUser(t testing.TB, consumer *kgo.Client, userID uint64, topics []string, timeout time.Duration) map[string]*kgo.Record {
	t.Helper()
	wantKey := strconv.FormatUint(userID, 10)
	wanted := make(map[string]struct{}, len(topics))
	for _, topic := range topics {
		wanted[topic] = struct{}{}
	}
	found := make(map[string]*kgo.Record, len(topics))
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	for len(found) < len(wanted) {
		fetches := consumer.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			t.Fatalf("consume Kafka records: %v", err)
		}
		fetches.EachRecord(func(record *kgo.Record) {
			if _, ok := wanted[record.Topic]; ok && string(record.Key) == wantKey {
				copyRecord := *record
				found[record.Topic] = &copyRecord
			}
		})
	}
	return found
}

func headerHex(record *kgo.Record, name string) string {
	for _, header := range record.Headers {
		if header.Key == name {
			return hex.EncodeToString(header.Value)
		}
	}
	return ""
}

func assertRedactedPayload(t testing.TB, payload []byte, version, bookID uint64) {
	t.Helper()
	var decoded struct {
		CacheVersion string `json:"cache_version"`
		Changes      []struct {
			BookID string `json:"book_id"`
			Type   string `json:"type"`
		} `json:"changes"`
	}
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("decode Kafka payload %q: %v", payload, err)
	}
	if decoded.CacheVersion != strconv.FormatUint(version, 10) || len(decoded.Changes) != 1 || decoded.Changes[0].BookID != strconv.FormatUint(bookID, 10) {
		t.Fatalf("Kafka payload = %#v, want version %d/book %d", decoded, version, bookID)
	}
	text := string(payload)
	for _, secret := range []string{"SECRET-INTEGRATION-BOOK", "SECRET-INTEGRATION-AUTHOR", "anchor", "percent"} {
		if strings.Contains(text, secret) {
			t.Fatalf("Kafka payload leaked %q: %s", secret, text)
		}
	}
}
