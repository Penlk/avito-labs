package tripcommands_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/mock/gomock"

	"github.com/Penlk/avito-labs/internal/consumer/tripcommands"
	"github.com/Penlk/avito-labs/internal/domain/trip"
	"github.com/Penlk/avito-labs/internal/usecase/trip/create"
)

const validCommand = `{
	"command_id":"33333333-3333-4333-8333-333333333333",
	"user_id":"22222222-2222-4222-8222-222222222222",
	"driver_id":"11111111-1111-4111-8111-111111111111",
	"start_point":{"latitude":55,"longitude":37},
	"end_point":{"latitude":56,"longitude":38},
	"price":1000,
	"issued_at":"2026-08-24T12:00:00Z"
}`

func TestHandleCreatesTrip(t *testing.T) {
	for _, test := range []struct {
		name  string
		body  string
		price int64
		zero  bool
	}{
		{name: "valid", body: validCommand, price: 1000},
		{name: "unknown field", body: strings.Replace(validCommand, "1000", `1000,"future_field":true`, 1), price: 1000},
		{name: "free trip", body: strings.Replace(validCommand, "1000", "0", 1)},
		{
			name:  "zero coordinates",
			body:  strings.NewReplacer("55", "0", "37", "0", "56", "0", "38", "0").Replace(validCommand),
			price: 1000, zero: true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			usecase := NewMocktripCreator(gomock.NewController(t))
			before := time.Now()
			ctx := t.Context()
			usecase.EXPECT().Create(ctx, uuid.MustParse("33333333-3333-4333-8333-333333333333"), gomock.Any()).DoAndReturn(
				func(_ context.Context, _ uuid.UUID, value trip.Trip) (create.CommandResult, error) {
					if value.Id() == uuid.Nil || value.DriverId().String() != "11111111-1111-4111-8111-111111111111" ||
						value.UserId().String() != "22222222-2222-4222-8222-222222222222" || value.Price().Rubles() != test.price {
						t.Fatalf("incorrect trip identity or price: %+v", value)
					}
					if value.State().String() != "active" || value.FinishedAt() != nil || value.LastPositionAt() != nil ||
						value.StartedAt().Before(before) || value.StartedAt().After(time.Now()) {
						t.Fatalf("incorrect new trip state or time: %+v", value)
					}
					startLatitude, startLongitude, endLatitude, endLongitude := 55.0, 37.0, 56.0, 38.0
					if test.zero {
						startLatitude, startLongitude, endLatitude, endLongitude = 0, 0, 0, 0
					}
					if value.StartPoint().Latitude() != startLatitude || value.StartPoint().Longitude() != startLongitude ||
						value.EndPoint().Latitude() != endLatitude || value.EndPoint().Longitude() != endLongitude {
						t.Fatal("command coordinates were converted incorrectly")
					}
					return create.CommandResult{TripID: value.Id()}, nil
				})
			if err := tripcommands.New(usecase, nil).Handle(ctx, &kgo.Record{Value: []byte(test.body)}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestHandleRejectsInvalidCommand(t *testing.T) {
	for _, test := range []struct {
		name string
		body string
	}{
		{"empty", ""},
		{"malformed", "{"},
		{"null", "null"},
		{"array", "[]"},
		{"multiple values", validCommand + "{}"},
		{"empty object", "{}"},
		{"invalid command ID", strings.Replace(validCommand, "33333333-3333-4333-8333-333333333333", "invalid", 1)},
		{"zero command ID", strings.Replace(validCommand, "33333333-3333-4333-8333-333333333333", uuid.Nil.String(), 1)},
		{"zero driver", strings.Replace(validCommand, "11111111-1111-4111-8111-111111111111", uuid.Nil.String(), 1)},
		{"zero user", strings.Replace(validCommand, "22222222-2222-4222-8222-222222222222", uuid.Nil.String(), 1)},
		{"negative price", strings.Replace(validCommand, "1000", "-1", 1)},
		{"fractional price", strings.Replace(validCommand, "1000", "1.5", 1)},
		{"null price", strings.Replace(validCommand, "1000", "null", 1)},
		{"invalid start latitude", strings.Replace(validCommand, "55", "91", 1)},
		{"invalid end longitude", strings.Replace(validCommand, "38", "181", 1)},
		{"null point", strings.Replace(validCommand, `{"latitude":55,"longitude":37}`, "null", 1)},
		{"invalid time", strings.Replace(validCommand, "2026-08-24T12:00:00Z", "yesterday", 1)},
		{"zero time", strings.Replace(validCommand, "2026-08-24T12:00:00Z", "0001-01-01T00:00:00Z", 1)},
		{"non-UTC time", strings.Replace(validCommand, "2026-08-24T12:00:00Z", "2026-08-24T15:00:00+03:00", 1)},
	} {
		t.Run(test.name, func(t *testing.T) {
			usecase := NewMocktripCreator(gomock.NewController(t))
			err := tripcommands.New(usecase, nil).Handle(t.Context(), &kgo.Record{Value: []byte(test.body)})
			if !errors.Is(err, tripcommands.ErrInvalidCommand) {
				t.Fatalf("expected invalid command, got %v", err)
			}
		})
	}
}

func TestHandleRejectsMissingFields(t *testing.T) {
	for _, field := range []string{"command_id", "user_id", "driver_id", "start_point", "end_point", "price", "issued_at"} {
		t.Run(field, func(t *testing.T) {
			var command map[string]json.RawMessage
			if err := json.Unmarshal([]byte(validCommand), &command); err != nil {
				t.Fatal(err)
			}
			delete(command, field)
			body, err := json.Marshal(command)
			if err != nil {
				t.Fatal(err)
			}
			usecase := NewMocktripCreator(gomock.NewController(t))
			if err := tripcommands.New(usecase, nil).Handle(t.Context(), &kgo.Record{Value: body}); !errors.Is(err, tripcommands.ErrInvalidCommand) {
				t.Fatalf("missing field was accepted: %v", err)
			}
		})
	}
}

func TestHandleRejectsMissingRecord(t *testing.T) {
	usecase := NewMocktripCreator(gomock.NewController(t))
	if err := tripcommands.New(usecase, nil).Handle(t.Context(), nil); !errors.Is(err, tripcommands.ErrInvalidCommand) {
		t.Fatalf("missing record was accepted: %v", err)
	}
}

func TestHandlePreservesUsecaseError(t *testing.T) {
	for _, cause := range []error{trip.ErrDriverBusy, errors.New("database unavailable"), context.Canceled} {
		t.Run(cause.Error(), func(t *testing.T) {
			usecase := NewMocktripCreator(gomock.NewController(t))
			usecase.EXPECT().Create(t.Context(), gomock.Any(), gomock.Any()).
				Return(create.CommandResult{}, fmt.Errorf("create: %w", cause))
			err := tripcommands.New(usecase, nil).Handle(t.Context(), &kgo.Record{Value: []byte(validCommand)})
			if !errors.Is(err, cause) || errors.Is(err, tripcommands.ErrInvalidCommand) {
				t.Fatalf("usecase error was changed: %v", err)
			}
		})
	}
}

func TestHandleDuplicateCommand(t *testing.T) {
	usecase := NewMocktripCreator(gomock.NewController(t))
	usecase.EXPECT().Create(t.Context(), uuid.MustParse("33333333-3333-4333-8333-333333333333"), gomock.Any()).
		Return(create.CommandResult{TripID: uuid.New(), Duplicate: true}, nil)
	if err := tripcommands.New(usecase, nil).Handle(t.Context(), &kgo.Record{Value: []byte(validCommand)}); err != nil {
		t.Fatalf("duplicate command failed: %v", err)
	}
}

func TestHandleRecordsConsumptionResult(t *testing.T) {
	for _, duplicate := range []bool{false, true} {
		name := "ok"
		if duplicate {
			name = "duplicate"
		}
		t.Run(name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			usecase, observer := NewMocktripCreator(ctrl), NewMockcommandObserver(ctrl)
			created := usecase.EXPECT().Create(t.Context(), gomock.Any(), gomock.Any()).
				Return(create.CommandResult{TripID: uuid.New(), Duplicate: duplicate}, nil)
			observer.EXPECT().Consumed(t.Context(), name).After(created)
			if err := tripcommands.New(usecase, observer).Handle(t.Context(), &kgo.Record{Value: []byte(validCommand)}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
