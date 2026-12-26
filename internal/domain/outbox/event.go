package outbox

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/Penlk/avito-labs/internal/domain/trip"
)

type Event struct {
	ID            uuid.UUID
	AggregateType string
	AggregateID   uuid.UUID
	Type          string
	Payload       []byte
	CreatedAt     time.Time
	Attempts      int
}

func NewTripCompleted(value trip.Trip) (Event, error) {
	finishedAt := value.FinishedAt()
	if finishedAt == nil {
		return Event{}, errors.New("trip must be completed before publishing")
	}
	id := uuid.New()
	event := tripCompletedEvent{
		EventID: id.String(), EventType: "trip.completed",
		TripID: value.Id().String(), UserID: value.UserId().String(), DriverID: value.DriverId().String(),
		Price: value.Price().Rubles(), StartedAt: value.StartedAt().UTC(), FinishedAt: finishedAt.UTC(),
		OccurredAt: time.Now().UTC(),
	}
	body, err := json.Marshal(event)
	if err != nil {
		return Event{}, fmt.Errorf("marshal trip completed event: %w", err)
	}

	return Event{
		ID: id, AggregateType: "trip", AggregateID: value.Id(), Type: event.EventType,
		Payload: body, CreatedAt: event.OccurredAt,
	}, nil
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
