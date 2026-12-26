package get

import (
	"context"

	tripv1 "github.com/Penlk/avito-labs/internal/generated/trip/v1"
	"github.com/Penlk/avito-labs/internal/grpc/convert"
	"github.com/Penlk/avito-labs/internal/grpc/domainerror"
	tripgrpc "github.com/Penlk/avito-labs/internal/grpc/trip"
)

type Handler struct {
	tripGetter tripGetter
}

func New(tripGetter tripGetter) *Handler {
	return &Handler{tripGetter: tripGetter}
}

func (h *Handler) GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	id, err := convert.ID(req.GetTripId(), "trip_id")
	if err != nil {
		return nil, domainerror.Status(err)
	}
	result, err := h.tripGetter.Get(ctx, id)
	if err != nil {
		return nil, domainerror.Status(err)
	}
	return tripgrpc.ToProto(result), nil
}
