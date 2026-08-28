package kafka

import (
	"context"
	"errors"
	"testing"

	"github.com/snailGoing/CloudBook/internal/domain"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Break caught: changing SyncProducer away from franz-go's real
// ProduceSync signature prevents process wiring from accepting *kgo.Client.
var _ SyncProducer = (*kgo.Client)(nil)

func TestNewClientRequiresAllInSyncReplicaAcknowledgements(t *testing.T) {
	// Break caught: a process can construct a publisher whose ProduceSync call
	// returns before Kafka's durable broker acknowledgement.
	client, err := NewClient([]string{"kafka-00.internal:9092"})
	if err != nil {
		t.Fatalf("NewClient() error = %v", err)
	}
	defer client.Close()
	if got := client.OptValue(kgo.RequiredAcks); got != kgo.AllISRAcks() {
		t.Fatalf("RequiredAcks = %#v, want %#v", got, kgo.AllISRAcks())
	}
}

func TestPublisherWaitsForBrokerAcknowledgementWithDecimalKeyAndEventIDHeader(t *testing.T) {
	// Break caught: asynchronous publication, a non-decimal key, missing binary
	// event ID header, or publishing a payload other than the redacted outbox data.
	client := &recordingClient{}
	publisher := NewPublisher(client)
	event := domain.OutboxEvent{EventID: domain.UUID{1, 2, 3}, UserID: 18446744073709551615, Payload: []byte(`{"cache_version":"9"}`)}

	if err := publisher.Publish(context.Background(), "bookshelf.state.changed.v1", "18446744073709551615", event); err != nil {
		t.Fatalf("Publish() error = %v", err)
	}
	if len(client.records) != 1 {
		t.Fatalf("records = %d, want 1", len(client.records))
	}
	record := client.records[0]
	if record.Topic != "bookshelf.state.changed.v1" || string(record.Key) != "18446744073709551615" || string(record.Value) != `{"cache_version":"9"}` {
		t.Fatalf("record = %#v, want topic/key/redacted payload", record)
	}
	if len(record.Headers) != 1 || record.Headers[0].Key != "event_id" || string(record.Headers[0].Value) != string(event.EventID[:]) {
		t.Fatalf("record headers = %#v, want binary event_id %x", record.Headers, event.EventID)
	}
}

func TestPublisherReturnsBrokerAcknowledgementFailure(t *testing.T) {
	// Break caught: treating an asynchronous broker failure as successful output.
	brokerErr := errors.New("not enough replicas")
	publisher := NewPublisher(&recordingClient{err: brokerErr})
	err := publisher.Publish(context.Background(), "bookshelf.audit.v1", "7", domain.OutboxEvent{EventID: domain.UUID{1}})
	if !errors.Is(err, brokerErr) {
		t.Fatalf("Publish() error = %v, want broker acknowledgement error", err)
	}
}

type recordingClient struct {
	records []*kgo.Record
	err     error
}

func (c *recordingClient) ProduceSync(_ context.Context, records ...*kgo.Record) kgo.ProduceResults {
	c.records = append(c.records, records...)
	return kgo.ProduceResults{{Record: records[0], Err: c.err}}
}
