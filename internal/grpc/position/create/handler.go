package create

import (
	"context"

	tripv1 "github.com/Penlk/avito-labs/internal/generated/trip/v1"
	"github.com/Penlk/avito-labs/internal/grpc/domainerror"
	positiongrpc "github.com/Penlk/avito-labs/internal/grpc/position"
)

type Handler struct {
	positionCreator positionCreator
}

func New(positionCreator positionCreator) *Handler {
	return &Handler{positionCreator: positionCreator}
}

func (h *Handler) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	pos, err := toDomain(req)
	if err != nil {
		return nil, domainerror.Status(err)
	}
	result, err := h.positionCreator.Create(ctx, *pos)
	if err != nil {
		return nil, domainerror.Status(err)
	}
	return positiongrpc.ToProto(result), nil
}
