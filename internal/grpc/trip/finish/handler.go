package finish

import (
	"context"

	tripv1 "github.com/Penlk/avito-labs/internal/generated/trip/v1"
	"github.com/Penlk/avito-labs/internal/grpc/convert"
	"github.com/Penlk/avito-labs/internal/grpc/domainerror"
	tripgrpc "github.com/Penlk/avito-labs/internal/grpc/trip"
)

type Handler struct {
	tripFinisher tripFinisher
}

func New(tripFinisher tripFinisher) *Handler {
	return &Handler{tripFinisher: tripFinisher}
}

func (h *Handler) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	id, err := convert.ID(req.GetTripId(), "trip_id")
	if err != nil {
		return nil, domainerror.Status(err)
	}
	result, err := h.tripFinisher.Finish(ctx, id)
	if err != nil {
		return nil, domainerror.Status(err)
	}
	return tripgrpc.ToProto(result), nil
}
