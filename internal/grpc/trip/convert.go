package trip

import (
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	domain "github.com/Penlk/avito-labs/internal/domain/trip"
	tripv1 "github.com/Penlk/avito-labs/internal/generated/trip/v1"
	"github.com/Penlk/avito-labs/internal/grpc/convert"
)

func ToProto(value domain.Trip) *tripv1.Trip {
	state := tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED
	switch value.State().(type) {
	case domain.ActiveState:
		state = tripv1.TripStatus_TRIP_STATUS_ACTIVE
	case domain.CompletedState:
		state = tripv1.TripStatus_TRIP_STATUS_COMPLETED
	}
	return &tripv1.Trip{
		Id: value.Id().String(), UserId: value.UserId().String(), DriverId: value.DriverId().String(),
		StartPoint: convert.CoordinatesToProto(value.StartPoint()), EndPoint: convert.CoordinatesToProto(value.EndPoint()),
		Price: value.Price().Rubles(), Status: state, StartedAt: timestamppb.New(value.StartedAt()),
		FinishedAt: optionalTime(value.FinishedAt()), LastPositionAt: optionalTime(value.LastPositionAt()),
	}
}

func optionalTime(value *time.Time) *timestamppb.Timestamp {
	if value == nil {
		return nil
	}
	return timestamppb.New(*value)
}
