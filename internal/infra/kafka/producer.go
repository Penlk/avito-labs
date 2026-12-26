package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Penlk/avito-labs/internal/domain/outbox"
	"github.com/Penlk/avito-labs/internal/domain/trip"
)

type Producer struct {
	client  recordProducer
	topic   string
	timeout time.Duration
}

func NewProducer(client recordProducer, topic string, timeout time.Duration) *Producer {
	return &Producer{client: client, topic: topic, timeout: timeout}
}

func (p *Producer) PublishTripCompleted(ctx context.Context, value trip.Trip) error {
	event, err := outbox.NewTripCompleted(value)
	if err != nil {
		return err
	}
	return p.PublishEvent(ctx, event)
}

func (p *Producer) PublishEvent(ctx context.Context, event outbox.Event) error {
	record := &kgo.Record{
		Topic: p.topic, Key: []byte(event.AggregateID.String()), Value: event.Payload,
		Headers: []kgo.RecordHeader{
			{Key: "event_type", Value: []byte(event.Type)},
			{Key: "event_id", Value: []byte(event.ID.String())},
			{Key: "content-type", Value: []byte("application/json")},
		},
	}
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	if err := p.client.ProduceSync(ctx, record).FirstErr(); err != nil {
		return fmt.Errorf("publish trip completed event: %w", err)
	}
	return nil
}
