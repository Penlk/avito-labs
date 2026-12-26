package convert

import (
	"errors"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Penlk/avito-labs/internal/domain/trip/vo"
	"github.com/Penlk/avito-labs/internal/domain/validation"
	tripv1 "github.com/Penlk/avito-labs/internal/generated/trip/v1"
)

func ID(value, field string) (uuid.UUID, error) {
	id, err := uuid.Parse(value)
	if err != nil {
		return uuid.Nil, validation.Error{Field: field, Reason: "must be uuid"}
	}
	if id == uuid.Nil {
		return uuid.Nil, validation.Error{Field: field, Reason: "must not be zero"}
	}
	return id, nil
}

func Coordinates(value *tripv1.Coordinates, field string) (vo.Coordinates, error) {
	if value == nil {
		return vo.Coordinates{}, validation.Error{Field: field, Reason: "is required"}
	}
	result, err := vo.NewCoordinates(value.Latitude, value.Longitude)
	var validationErr validation.Error
	if errors.As(err, &validationErr) {
		validationErr.Field = field + "." + validationErr.Field
		return vo.Coordinates{}, validationErr
	}
	return result, err
}

func Time(value *timestamppb.Timestamp, field string) (time.Time, error) {
	if value == nil {
		return time.Time{}, validation.Error{Field: field, Reason: "is required"}
	}
	if err := value.CheckValid(); err != nil {
		return time.Time{}, validation.Error{Field: field, Reason: "must be a valid timestamp"}
	}
	return value.AsTime(), nil
}

func CoordinatesToProto(value vo.Coordinates) *tripv1.Coordinates {
	return &tripv1.Coordinates{Latitude: value.Latitude(), Longitude: value.Longitude()}
}
