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

	"github.com/twmb/franz-go/pkg/kgo"
)

var relayTopics = []string{"bookshelf.state.changed.v1", "bookshelf.audit.v1"}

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
