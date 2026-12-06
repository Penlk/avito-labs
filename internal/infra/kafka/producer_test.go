package kafka_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/mock/gomock"

	"github.com/Penlk/avito-labs/internal/domain/trip"
	"github.com/Penlk/avito-labs/internal/domain/trip/vo"
	"github.com/Penlk/avito-labs/internal/infra/kafka"
)

const (
	testTopic         = "trip.events.test"
	expectedEventType = "trip.completed"
)

func completedTrip(t *testing.T) trip.Trip {
	t.Helper()
	startPoint, err := vo.NewCoordinates(55, 37)
	if err != nil {
		t.Fatal(err)
	}
	endPoint, err := vo.NewCoordinates(56, 38)
	if err != nil {
		t.Fatal(err)
	}
	price, err := vo.NewPrice(1450)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, time.November, 22, 16, 0, 0, 123, time.FixedZone("test", 3*60*60))
	finishedAt := at.Add(18 * time.Minute)
	return *trip.RestoreTrip(uuid.New(), uuid.New(), uuid.New(), endPoint, &finishedAt, nil,
		price, startPoint, at, trip.CompletedState{})
}

func TestPublishTripCompletedRecord(t *testing.T) {
	client := NewMockrecordProducer(gomock.NewController(t))
	value := completedTrip(t)
	var record *kgo.Record
	client.EXPECT().ProduceSync(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, records ...*kgo.Record) kgo.ProduceResults {
			deadline, ok := ctx.Deadline()
			if !ok || deadline.After(time.Now().Add(time.Second)) {
				t.Error("publication has no configured timeout")
			}
			record = records[0]
			return kgo.ProduceResults{{Record: record}}
		})
	before := time.Now()
	if err := kafka.NewProducer(client, testTopic, time.Second).PublishTripCompleted(t.Context(), value); err != nil {
		t.Fatal(err)
	}
	after := time.Now()
	if record.Topic != testTopic || string(record.Key) != value.Id().String() {
		t.Fatalf("incorrect destination or key: %v", record)
	}
	var event map[string]json.RawMessage
	if err := json.Unmarshal(record.Value, &event); err != nil {
		t.Fatal(err)
	}
	if len(event) != 9 {
		t.Fatalf("unexpected event fields: %s", record.Value)
	}
	for key, expected := range map[string]string{
		"event_type": expectedEventType, "trip_id": value.Id().String(),
		"user_id": value.UserId().String(), "driver_id": value.DriverId().String(),
	} {
		var actual string
		if err := json.Unmarshal(event[key], &actual); err != nil || actual != expected {
			t.Fatalf("event[%s]=%s, want %q", key, event[key], expected)
		}
	}
	var eventID string
	if err := json.Unmarshal(event["event_id"], &eventID); err != nil {
		t.Fatal(err)
	}
	if id, err := uuid.Parse(eventID); err != nil || id == uuid.Nil {
		t.Fatalf("invalid event_id=%q", eventID)
	}
	var price int64
	if err := json.Unmarshal(event["price"], &price); err != nil || price != value.Price().Rubles() {
		t.Fatalf("invalid event price: %s", event["price"])
	}
	for key, expected := range map[string]time.Time{
		"started_at": value.StartedAt(), "finished_at": *value.FinishedAt(),
	} {
		var actual time.Time
		if err := json.Unmarshal(event[key], &actual); err != nil || !actual.Equal(expected) ||
			!strings.HasSuffix(string(event[key]), "Z\"") {
			t.Fatalf("invalid UTC timestamp %s=%s", key, event[key])
		}
	}
	var occurredAt time.Time
	if err := json.Unmarshal(event["occurred_at"], &occurredAt); err != nil ||
		occurredAt.Before(before) || occurredAt.After(after) || !strings.HasSuffix(string(event["occurred_at"]), "Z\"") {
		t.Fatalf("invalid occurred_at=%s", event["occurred_at"])
	}
	headers := make(map[string]string)
	for _, header := range record.Headers {
		headers[header.Key] = string(header.Value)
	}
	if len(record.Headers) != 3 || headers["event_id"] != eventID || headers["event_type"] != expectedEventType ||
		headers["content-type"] != "application/json" {
		t.Fatalf("unexpected headers: %v", record.Headers)
	}
}

func TestPublishTripCompletedError(t *testing.T) {
	client := NewMockrecordProducer(gomock.NewController(t))
	cause := errors.New("broker unavailable")
	client.EXPECT().ProduceSync(gomock.Any(), gomock.Any()).Return(kgo.ProduceResults{{Err: cause}})
	err := kafka.NewProducer(client, testTopic, time.Second).PublishTripCompleted(t.Context(), completedTrip(t))
	if !errors.Is(err, cause) {
		t.Fatalf("broker error was lost: %v", err)
	}
}

func TestPublishTripCompletedTimeout(t *testing.T) {
	for _, callerTimeout := range []time.Duration{0, 100 * time.Millisecond} {
		t.Run(callerTimeout.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client := NewMockrecordProducer(gomock.NewController(t))
				client.EXPECT().ProduceSync(gomock.Any(), gomock.Any()).DoAndReturn(
					func(ctx context.Context, _ ...*kgo.Record) kgo.ProduceResults {
						<-ctx.Done()
						return kgo.ProduceResults{{Err: ctx.Err()}}
					})
				ctx := t.Context()
				expected := time.Second
				if callerTimeout > 0 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, callerTimeout)
					defer cancel()
					expected = callerTimeout
				}
				started := time.Now()
				err := kafka.NewProducer(client, testTopic, time.Second).PublishTripCompleted(ctx, completedTrip(t))
				if !errors.Is(err, context.DeadlineExceeded) || time.Since(started) != expected {
					t.Fatalf("elapsed=%v err=%v", time.Since(started), err)
				}
			})
		})
	}
}

func TestPublishTripCompletedCanceled(t *testing.T) {
	client := NewMockrecordProducer(gomock.NewController(t))
	client.EXPECT().ProduceSync(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, _ ...*kgo.Record) kgo.ProduceResults {
			return kgo.ProduceResults{{Err: ctx.Err()}}
		})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := kafka.NewProducer(client, testTopic, time.Second).PublishTripCompleted(ctx, completedTrip(t))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation was lost: %v", err)
	}
}

func TestPublishTripCompletedInvalidPayload(t *testing.T) {
	for _, tt := range []struct {
		name string
		trip trip.Trip
	}{
		{"unfinished", trip.Trip{}},
		{"invalid time", *trip.RestoreTrip(uuid.New(), uuid.New(), uuid.New(), vo.Coordinates{},
			new(time.Now()), nil, vo.Price{}, vo.Coordinates{}, time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC),
			trip.CompletedState{})},
	} {
		t.Run(tt.name, func(t *testing.T) {
			client := NewMockrecordProducer(gomock.NewController(t))
			if err := kafka.NewProducer(client, testTopic, time.Second).PublishTripCompleted(t.Context(), tt.trip); err == nil {
				t.Fatal("invalid event was accepted")
			}
		})
	}
}
