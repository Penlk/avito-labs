package grpc

import (
	"context"

	tripv1 "github.com/Penlk/avito-labs/internal/generated/trip/v1"
	positioncreate "github.com/Penlk/avito-labs/internal/grpc/position/create"
	positionget "github.com/Penlk/avito-labs/internal/grpc/position/get"
	"github.com/Penlk/avito-labs/internal/grpc/trip/create"
	"github.com/Penlk/avito-labs/internal/grpc/trip/finish"
	"github.com/Penlk/avito-labs/internal/grpc/trip/get"
)

type Handler struct {
	tripv1.UnimplementedTripServiceServer
	create        *create.Handler
	get           *get.Handler
	finish        *finish.Handler
	addPosition   *positioncreate.Handler
	listPositions *positionget.Handler
}

// New connects all five RPC methods to the existing usecases.
// Register the result with tripv1.RegisterTripServiceServer.
func New(
	creator tripCreator, getter tripGetter, finisher tripFinisher,
	positionCreator positionCreator, positionLister positionLister,
) *Handler {
	return &Handler{
		create: create.New(creator), get: get.New(getter), finish: finish.New(finisher),
		addPosition: positioncreate.New(positionCreator), listPositions: positionget.New(positionLister),
	}
}

func (h *Handler) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	return h.create.CreateTrip(ctx, req)
}

func (h *Handler) GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	return h.get.GetTrip(ctx, req)
}

func (h *Handler) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	return h.finish.FinishTrip(ctx, req)
}

func (h *Handler) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	return h.addPosition.AddPosition(ctx, req)
}

func (h *Handler) ListPositions(
	ctx context.Context, req *tripv1.ListPositionsRequest,
) (*tripv1.ListPositionsResponse, error) {
	return h.listPositions.ListPositions(ctx, req)
}

var _ tripv1.TripServiceServer = (*Handler)(nil)
