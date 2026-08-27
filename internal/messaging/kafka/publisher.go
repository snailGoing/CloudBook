// Package kafka adapts outbox events to synchronously acknowledged Kafka records.
package kafka

import (
	"context"

	"github.com/snailGoing/CloudBook/internal/domain"
	"github.com/twmb/franz-go/pkg/kgo"
)

const eventIDHeader = "event_id"

// SyncProducer is the franz-go boundary used by Publisher. ProduceSync returns
// only after the broker has acknowledged the record or returned an error.
type SyncProducer interface {
	ProduceSync(context.Context, ...*kgo.Record) error
}

// Publisher publishes redacted outbox events through franz-go.
type Publisher struct {
	client SyncProducer
}

// NewPublisher creates a Publisher around a franz-go synchronous producer.
func NewPublisher(client SyncProducer) *Publisher {
	return &Publisher{client: client}
}

// Publish sends one record and waits for its broker acknowledgement.
func (p *Publisher) Publish(ctx context.Context, topic, key string, event domain.OutboxEvent) error {
	record := &kgo.Record{
		Topic:   topic,
		Key:     []byte(key),
		Value:   append([]byte(nil), event.Payload...),
		Headers: []kgo.RecordHeader{{Key: eventIDHeader, Value: append([]byte(nil), event.EventID[:]...)}},
	}
	return p.client.ProduceSync(ctx, record)
}
