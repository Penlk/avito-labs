package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Penlk/avito-labs/internal/domain/trip"
)

const tripCompletedType = "trip.completed"

type Producer struct {
	client  recordProducer
	topic   string
	timeout time.Duration
}

func NewProducer(client recordProducer, topic string, timeout time.Duration) *Producer {
	return &Producer{client: client, topic: topic, timeout: timeout}
}

func (p *Producer) PublishTripCompleted(ctx context.Context, value trip.Trip) error {
	finishedAt := value.FinishedAt()
	if finishedAt == nil {
		return errors.New("trip must be completed before publishing")
	}
	event := tripCompletedEvent{
		EventID: uuid.NewString(), EventType: tripCompletedType,
		TripID: value.Id().String(), UserID: value.UserId().String(), DriverID: value.DriverId().String(),
		Price: value.Price().Rubles(), StartedAt: value.StartedAt().UTC(), FinishedAt: finishedAt.UTC(),
		OccurredAt: time.Now().UTC(),
	}
	body, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal trip completed event: %w", err)
	}
	record := &kgo.Record{
		Topic: p.topic, Key: []byte(event.TripID), Value: body,
		Headers: []kgo.RecordHeader{
			{Key: "event_type", Value: []byte(event.EventType)},
			{Key: "event_id", Value: []byte(event.EventID)},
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

type tripCompletedEvent struct {
	EventID    string    `json:"event_id"`
	EventType  string    `json:"event_type"`
	TripID     string    `json:"trip_id"`
	UserID     string    `json:"user_id"`
	DriverID   string    `json:"driver_id"`
	Price      int64     `json:"price"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	OccurredAt time.Time `json:"occurred_at"`
}
