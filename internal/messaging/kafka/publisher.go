// Package kafka adapts outbox events to synchronously acknowledged Kafka records.
package kafka

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/snailGoing/CloudBook/internal/domain"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const (
	eventIDHeader     = "event_id"
	StateChangedTopic = "bookshelf.state.changed.v1"
	AuditTopic        = "bookshelf.audit.v1"
)

var fixedTopics = [...]string{StateChangedTopic, AuditTopic}

// NewClient constructs a producer client that waits for all in-sync replicas
// before Kafka acknowledges a record. Process configuration supplies brokers;
// acknowledgement policy remains owned by this package.
func NewClient(brokers []string, deliveryTimeout time.Duration) (*kgo.Client, error) {
	if deliveryTimeout <= 0 {
		return nil, fmt.Errorf("Kafka delivery timeout must be positive")
	}
	return kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordDeliveryTimeout(deliveryTimeout),
	)
}

// TopicConfig is the complete fixed-topic storage contract.
type TopicConfig struct {
	Partitions        int
	ReplicationFactor int
	Retention         time.Duration
}

// AdminRequester is the franz-go request boundary used for topic initialization.
type AdminRequester interface {
	Request(context.Context, kmsg.Request) (kmsg.Response, error)
}

// EnsureTopics creates the two application topics. Existing topics are success,
// making the startup operation safe to repeat.
func EnsureTopics(ctx context.Context, client AdminRequester, config TopicConfig) error {
	if client == nil || config.Partitions <= 0 || config.Partitions > int(^uint32(0)>>1) || config.ReplicationFactor <= 0 || config.ReplicationFactor > int(^uint16(0)>>1) || config.Retention <= 0 {
		return fmt.Errorf("invalid Kafka topic configuration")
	}
	retention := strconv.FormatInt(config.Retention.Milliseconds(), 10)
	request := &kmsg.CreateTopicsRequest{TimeoutMillis: int32((30 * time.Second).Milliseconds())}
	for _, name := range fixedTopics {
		request.Topics = append(request.Topics, kmsg.CreateTopicsRequestTopic{
			Topic:             name,
			NumPartitions:     int32(config.Partitions),
			ReplicationFactor: int16(config.ReplicationFactor),
			Configs:           []kmsg.CreateTopicsRequestTopicConfig{{Name: "retention.ms", Value: &retention}},
		})
	}
	response, err := client.Request(ctx, request)
	if err != nil {
		return fmt.Errorf("initialize Kafka topics: %w", err)
	}
	created, ok := response.(*kmsg.CreateTopicsResponse)
	if !ok {
		return fmt.Errorf("initialize Kafka topics: unexpected response")
	}
	if len(created.Topics) != len(fixedTopics) {
		return fmt.Errorf("initialize Kafka topics: incomplete response")
	}
	for _, topic := range created.Topics {
		if err := kerr.ErrorForCode(topic.ErrorCode); err != nil && topic.ErrorCode != kerr.TopicAlreadyExists.Code {
			return fmt.Errorf("initialize Kafka topic %q: %w", topic.Topic, err)
		}
	}
	return nil
}

// SyncProducer is the franz-go boundary used by Publisher. ProduceSync returns
// only after the broker has acknowledged the record or returned an error.
type SyncProducer interface {
	ProduceSync(context.Context, ...*kgo.Record) kgo.ProduceResults
}

// Publisher publishes redacted outbox events through franz-go.
type Publisher struct {
	client  SyncProducer
	timeout time.Duration
}

// NewPublisher creates a Publisher around a franz-go synchronous producer.
func NewPublisher(client SyncProducer, timeout time.Duration) *Publisher {
	return &Publisher{client: client, timeout: timeout}
}

// Publish sends one record and waits for its broker acknowledgement.
func (p *Publisher) Publish(ctx context.Context, topic, key string, event domain.OutboxEvent) error {
	if p.client == nil || p.timeout <= 0 {
		return fmt.Errorf("Kafka publisher is not configured")
	}
	publishCtx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	record := &kgo.Record{
		Topic:   topic,
		Key:     []byte(key),
		Value:   append([]byte(nil), event.Payload...),
		Headers: []kgo.RecordHeader{{Key: eventIDHeader, Value: append([]byte(nil), event.EventID[:]...)}},
	}
	return p.client.ProduceSync(publishCtx, record).FirstErr()
}
