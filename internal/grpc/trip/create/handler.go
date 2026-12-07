package create

import (
	"context"

	tripv1 "github.com/Penlk/avito-labs/internal/generated/trip/v1"
	"github.com/Penlk/avito-labs/internal/grpc/domainerror"
	tripgrpc "github.com/Penlk/avito-labs/internal/grpc/trip"
)

type Handler struct {
	tripCreator tripCreator
}

func New(tripCreator tripCreator) *Handler {
	return &Handler{
		tripCreator: tripCreator,
	}
}

func (h *Handler) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	createTrip, err := toDomain(req)
	if err != nil {
		return nil, domainerror.Status(err)
	}

	result, err := h.tripCreator.Create(ctx, *createTrip)
	if err != nil {
		return nil, domainerror.Status(err)
	}
	return tripgrpc.ToProto(result), nil
}
