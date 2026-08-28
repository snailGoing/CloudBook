package kafka

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/snailGoing/CloudBook/internal/domain"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Break caught: changing SyncProducer away from franz-go's real
// ProduceSync signature prevents process wiring from accepting *kgo.Client.
var _ SyncProducer = (*kgo.Client)(nil)

func TestNewClientRequiresAllInSyncReplicaAcknowledgements(t *testing.T) {
	// Break caught: a process can construct a publisher whose ProduceSync call
	// returns before Kafka's durable broker acknowledgement.
	client, err := NewClient([]string{"kafka-00.internal:9092"}, 5*time.Second)
	if err != nil {
		t.Fatalf("NewClient() error = %v", err)
	}
	defer client.Close()
	if got := client.OptValue(kgo.RequiredAcks); got != kgo.AllISRAcks() {
		t.Fatalf("RequiredAcks = %#v, want %#v", got, kgo.AllISRAcks())
	}
	if got := client.OptValue(kgo.AllowAutoTopicCreation); got != false {
		t.Fatalf("AllowAutoTopicCreation = %#v, want false", got)
	}
	if got := client.OptValue(kgo.RecordDeliveryTimeout); got != 5*time.Second {
		t.Fatalf("RecordDeliveryTimeout = %#v, want 5s", got)
	}
}

func TestPublisherWaitsForBrokerAcknowledgementWithDecimalKeyAndEventIDHeader(t *testing.T) {
	// Break caught: asynchronous publication, a non-decimal key, missing binary
	// event ID header, or publishing a payload other than the redacted outbox data.
	client := &recordingClient{}
	publisher := NewPublisher(client, time.Second)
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
	publisher := NewPublisher(&recordingClient{err: brokerErr}, time.Second)
	err := publisher.Publish(context.Background(), "bookshelf.audit.v1", "7", domain.OutboxEvent{EventID: domain.UUID{1}})
	if !errors.Is(err, brokerErr) {
		t.Fatalf("Publish() error = %v, want broker acknowledgement error", err)
	}
}

func TestPublisherTimesOutWhenBrokerNeverRecovers(t *testing.T) {
	publisher := NewPublisher(blockingClient{}, 20*time.Millisecond)
	started := time.Now()
	err := publisher.Publish(context.Background(), "bookshelf.state.changed.v1", "7", domain.OutboxEvent{EventID: domain.UUID{1}})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Publish() error = %v, want deadline exceeded", err)
	}
	if elapsed := time.Since(started); elapsed > 250*time.Millisecond {
		t.Fatalf("Publish() took %v, want bounded failure", elapsed)
	}
}

func TestEnsureTopicsIsIdempotentAndUsesExplicitSettings(t *testing.T) {
	admin := &recordingAdmin{alreadyExists: true}
	cfg := TopicConfig{Partitions: 12, ReplicationFactor: 2, Retention: 72 * time.Hour}
	for run := 0; run < 2; run++ {
		if err := EnsureTopics(context.Background(), admin, cfg); err != nil {
			t.Fatalf("EnsureTopics() run %d error = %v", run+1, err)
		}
	}
	if len(admin.requests) != 2 {
		t.Fatalf("topic creation requests = %d, want 2 idempotent attempts", len(admin.requests))
	}
	request := admin.requests[0]
	if len(request.Topics) != 2 {
		t.Fatalf("topics = %#v, want two fixed topics", request.Topics)
	}
	wantNames := []string{"bookshelf.state.changed.v1", "bookshelf.audit.v1"}
	for index, topic := range request.Topics {
		if topic.Topic != wantNames[index] || topic.NumPartitions != 12 || topic.ReplicationFactor != 2 || len(topic.Configs) != 1 || topic.Configs[0].Name != "retention.ms" || topic.Configs[0].Value == nil || *topic.Configs[0].Value != "259200000" {
			t.Fatalf("topic %d = %#v, want explicit name/partitions/replication/retention", index, topic)
		}
	}
}

type recordingClient struct {
	records []*kgo.Record
	err     error
}

type blockingClient struct{}

func (blockingClient) ProduceSync(ctx context.Context, records ...*kgo.Record) kgo.ProduceResults {
	<-ctx.Done()
	return kgo.ProduceResults{{Record: records[0], Err: ctx.Err()}}
}

type recordingAdmin struct {
	requests      []*kmsg.CreateTopicsRequest
	alreadyExists bool
}

func (a *recordingAdmin) Request(_ context.Context, request kmsg.Request) (kmsg.Response, error) {
	create, ok := request.(*kmsg.CreateTopicsRequest)
	if !ok {
		return nil, errors.New("unexpected request type")
	}
	copyRequest := *create
	copyRequest.Topics = append([]kmsg.CreateTopicsRequestTopic(nil), create.Topics...)
	a.requests = append(a.requests, &copyRequest)
	response := &kmsg.CreateTopicsResponse{}
	for _, topic := range create.Topics {
		code := int16(0)
		if a.alreadyExists {
			code = kerr.TopicAlreadyExists.Code
		}
		response.Topics = append(response.Topics, kmsg.CreateTopicsResponseTopic{Topic: topic.Topic, ErrorCode: code})
	}
	return response, nil
}

func (c *recordingClient) ProduceSync(_ context.Context, records ...*kgo.Record) kgo.ProduceResults {
	c.records = append(c.records, records...)
	return kgo.ProduceResults{{Record: records[0], Err: c.err}}
}
