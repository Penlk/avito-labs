package create

import (
	"github.com/Penlk/avito-labs/internal/domain/position"
	"github.com/Penlk/avito-labs/internal/domain/validation"
	tripv1 "github.com/Penlk/avito-labs/internal/generated/trip/v1"
	"github.com/Penlk/avito-labs/internal/grpc/convert"
)

func toDomain(req *tripv1.AddPositionRequest) (*position.Position, error) {
	if req == nil {
		return nil, validation.Error{Field: "request", Reason: "is required"}
	}
	id, err := convert.ID(req.TripId, "trip_id")
	if err != nil {
		return nil, err
	}
	coordinates, err := convert.Coordinates(req.Coordinates, "coordinates")
	if err != nil {
		return nil, err
	}
	recordedAt, err := convert.Time(req.RecordedAt, "recorded_at")
	if err != nil {
		return nil, err
	}
	return position.NewPosition(id, coordinates, recordedAt)
}
