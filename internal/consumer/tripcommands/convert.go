package tripcommands

import (
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/Penlk/avito-labs/internal/domain/trip"
	"github.com/Penlk/avito-labs/internal/domain/trip/vo"
)

type createTripCommand struct {
	CommandID  uuid.UUID   `json:"command_id"`
	UserID     uuid.UUID   `json:"user_id"`
	DriverID   uuid.UUID   `json:"driver_id"`
	StartPoint coordinates `json:"start_point"`
	EndPoint   coordinates `json:"end_point"`
	Price      *int64      `json:"price"`
	IssuedAt   time.Time   `json:"issued_at"`
}

type coordinates struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
}

func toDomain(body createTripCommand) (*trip.Trip, error) {
	if body.CommandID == uuid.Nil {
		return nil, trip.ValidationError{Field: "command_id", Reason: "must not be zero"}
	}
	if body.IssuedAt.IsZero() {
		return nil, trip.ValidationError{Field: "issued_at", Reason: "is required"}
	}
	if _, offset := body.IssuedAt.Zone(); offset != 0 {
		return nil, trip.ValidationError{Field: "issued_at", Reason: "must be in UTC"}
	}
	startPoint, err := toCoordinates("start_point", body.StartPoint)
	if err != nil {
		return nil, err
	}
	endPoint, err := toCoordinates("end_point", body.EndPoint)
	if err != nil {
		return nil, err
	}
	if body.Price == nil {
		return nil, trip.ValidationError{Field: "price", Reason: "is required"}
	}
	price, err := vo.NewPrice(*body.Price)
	if err != nil {
		return nil, err
	}
	return trip.NewTrip(body.DriverID, body.UserID, endPoint, price, startPoint)
}

func toCoordinates(field string, value coordinates) (vo.Coordinates, error) {
	if value.Latitude == nil || value.Longitude == nil {
		return vo.Coordinates{}, trip.ValidationError{Field: field, Reason: "latitude and longitude are required"}
	}
	point, err := vo.NewCoordinates(*value.Latitude, *value.Longitude)
	var validation trip.ValidationError
	if errors.As(err, &validation) {
		validation.Field = field + "." + validation.Field
		return vo.Coordinates{}, validation
	}
	return point, err
}
