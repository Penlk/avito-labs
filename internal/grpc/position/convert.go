package position

import (
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Penlk/avito-labs/internal/domain/position"
	tripv1 "github.com/Penlk/avito-labs/internal/generated/trip/v1"
	"github.com/Penlk/avito-labs/internal/grpc/convert"
)

func ToProto(value position.Position) *tripv1.Position {
	return &tripv1.Position{
		Id: value.Id(), TripId: value.TripId().String(),
		Coordinates: convert.CoordinatesToProto(value.Coordinates()), RecordedAt: timestamppb.New(value.RecordedAt()),
	}
}
