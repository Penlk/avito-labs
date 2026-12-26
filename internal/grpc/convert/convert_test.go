package convert_test

import (
	"errors"
	"math"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Penlk/avito-labs/internal/domain/validation"
	tripv1 "github.com/Penlk/avito-labs/internal/generated/trip/v1"
	"github.com/Penlk/avito-labs/internal/grpc/convert"
)

func TestTime(t *testing.T) {
	tests := []struct {
		name  string
		value *timestamppb.Timestamp
		valid bool
	}{
		{"missing", nil, false},
		{"negative nanos", &timestamppb.Timestamp{Nanos: -1}, false},
		{"overflow nanos", &timestamppb.Timestamp{Nanos: 1000000000}, false},
		{"out of range", &timestamppb.Timestamp{Seconds: 253402300800}, false},
		{"epoch", &timestamppb.Timestamp{}, true},
		{"Go zero time", timestamppb.New(time.Time{}), true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := convert.Time(tt.value, "recorded_at")
			if tt.valid {
				if err != nil || !result.Equal(tt.value.AsTime()) {
					t.Fatalf("time=%v err=%v", result, err)
				}
				return
			}
			var invalid validation.Error
			if !errors.As(err, &invalid) || invalid.Field != "recorded_at" {
				t.Fatalf("expected validation error, got %v", err)
			}
		})
	}
}

func TestCoordinates(t *testing.T) {
	tests := []struct {
		name  string
		value *tripv1.Coordinates
		field string
	}{
		{"missing", nil, "coordinates"},
		{"invalid latitude", &tripv1.Coordinates{Latitude: 91}, "coordinates.latitude"},
		{"invalid longitude", &tripv1.Coordinates{Longitude: 181}, "coordinates.longitude"},
		{"NaN", &tripv1.Coordinates{Latitude: math.NaN()}, "coordinates.latitude"},
		{"infinity", &tripv1.Coordinates{Longitude: math.Inf(1)}, "coordinates.longitude"},
		{"zero coordinates", &tripv1.Coordinates{}, ""},
		{"boundary", &tripv1.Coordinates{Latitude: -90, Longitude: 180}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := convert.Coordinates(tt.value, "coordinates")
			if tt.field == "" {
				if err != nil || result.Latitude() != tt.value.Latitude || result.Longitude() != tt.value.Longitude {
					t.Fatalf("coordinates=%v err=%v", result, err)
				}
				return
			}
			var invalid validation.Error
			if !errors.As(err, &invalid) || invalid.Field != tt.field {
				t.Fatalf("expected validation error for %s, got %v", tt.field, err)
			}
		})
	}
}
