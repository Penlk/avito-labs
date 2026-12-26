package create

import (
	domain "github.com/Penlk/avito-labs/internal/domain/trip"
	"github.com/Penlk/avito-labs/internal/domain/trip/vo"
	"github.com/Penlk/avito-labs/internal/domain/validation"
	tripv1 "github.com/Penlk/avito-labs/internal/generated/trip/v1"
	"github.com/Penlk/avito-labs/internal/grpc/convert"
)

func toDomain(req *tripv1.CreateTripRequest) (*domain.Trip, error) {
	if req == nil {
		return nil, validation.Error{Field: "request", Reason: "is required"}
	}

	userId, err := convert.ID(req.UserId, "user_id")
	if err != nil {
		return nil, err
	}
	driverId, err := convert.ID(req.DriverId, "driver_id")
	if err != nil {
		return nil, err
	}

	startPoint, err := convert.Coordinates(req.StartPoint, "start_point")
	if err != nil {
		return nil, err
	}
	endPoint, err := convert.Coordinates(req.EndPoint, "end_point")
	if err != nil {
		return nil, err
	}

	price, err := vo.NewPrice(req.Price)
	if err != nil {
		return nil, err
	}

	return domain.NewTrip(driverId, userId, endPoint, price, startPoint)
}
