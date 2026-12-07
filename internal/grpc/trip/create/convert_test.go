package create

import (
	"errors"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Penlk/avito-labs/internal/domain/validation"
	tripv1 "github.com/Penlk/avito-labs/internal/generated/trip/v1"
	"github.com/Penlk/avito-labs/internal/grpc/domainerror"
)

func validCreateTripRequest() *tripv1.CreateTripRequest {
	return &tripv1.CreateTripRequest{
		UserId:     "22222222-2222-4222-8222-222222222222",
		DriverId:   "11111111-1111-4111-8111-111111111111",
		StartPoint: &tripv1.Coordinates{Latitude: 55, Longitude: 37},
		EndPoint:   &tripv1.Coordinates{Latitude: 56, Longitude: 38},
		Price:      1000,
	}
}

func TestToDomainConvertsRequest(t *testing.T) {
	req := validCreateTripRequest()
	trip, err := toDomain(req)
	if err != nil {
		t.Fatal(err)
	}
	if trip.UserId().String() != req.UserId || trip.DriverId().String() != req.DriverId ||
		trip.StartPoint().Latitude() != req.StartPoint.Latitude ||
		trip.StartPoint().Longitude() != req.StartPoint.Longitude ||
		trip.EndPoint().Latitude() != req.EndPoint.Latitude ||
		trip.EndPoint().Longitude() != req.EndPoint.Longitude || trip.Price().Rubles() != req.Price {
		t.Fatal("request was converted incorrectly")
	}
}

func TestToDomainInvalidInputMapsToInvalidArgument(t *testing.T) {
	tests := []struct {
		name   string
		change func(*tripv1.CreateTripRequest) *tripv1.CreateTripRequest
		field  string
	}{
		{"nil request", func(_ *tripv1.CreateTripRequest) *tripv1.CreateTripRequest { return nil }, "request"},
		{"invalid user", func(r *tripv1.CreateTripRequest) *tripv1.CreateTripRequest {
			r.UserId = "invalid"
			return r
		}, "user_id"},
		{"invalid driver", func(r *tripv1.CreateTripRequest) *tripv1.CreateTripRequest {
			r.DriverId = "invalid"
			return r
		}, "driver_id"},
		{"missing start point", func(r *tripv1.CreateTripRequest) *tripv1.CreateTripRequest {
			r.StartPoint = nil
			return r
		}, "start_point"},
		{"missing end point", func(r *tripv1.CreateTripRequest) *tripv1.CreateTripRequest {
			r.EndPoint = nil
			return r
		}, "end_point"},
		{"invalid latitude", func(r *tripv1.CreateTripRequest) *tripv1.CreateTripRequest {
			r.StartPoint.Latitude = 91
			return r
		}, "start_point.latitude"},
		{"invalid longitude", func(r *tripv1.CreateTripRequest) *tripv1.CreateTripRequest {
			r.EndPoint.Longitude = 181
			return r
		}, "end_point.longitude"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			trip, err := toDomain(tt.change(validCreateTripRequest()))
			var validationErr validation.Error
			if trip != nil || !errors.As(err, &validationErr) || validationErr.Field != tt.field {
				t.Fatalf("expected validation error for %s, got trip=%v err=%v", tt.field, trip, err)
			}
			if code := status.Code(domainerror.Status(err)); code != codes.InvalidArgument {
				t.Fatalf("gRPC code=%v, want InvalidArgument", code)
			}
		})
	}
}
