package get

import (
	"context"

	tripv1 "github.com/Penlk/avito-labs/internal/generated/trip/v1"
	"github.com/Penlk/avito-labs/internal/grpc/domainerror"
	positiongrpc "github.com/Penlk/avito-labs/internal/grpc/position"
)

type Handler struct {
	positionLister positionLister
}

func New(positionLister positionLister) *Handler {
	return &Handler{positionLister: positionLister}
}

// ListPositions includes both time boundaries; a zero limit returns all matching positions.
func (h *Handler) ListPositions(
	ctx context.Context, req *tripv1.ListPositionsRequest,
) (*tripv1.ListPositionsResponse, error) {
	query, err := toQuery(req)
	if err != nil {
		return nil, domainerror.Status(err)
	}
	positions, err := h.positionLister.GetByTripId(ctx, query.tripID)
	if err != nil {
		return nil, domainerror.Status(err)
	}
	result := make([]*tripv1.Position, 0, len(positions))
	for _, pos := range positions {
		recordedAt := pos.RecordedAt()
		if query.from != nil && recordedAt.Before(*query.from) || query.to != nil && recordedAt.After(*query.to) {
			continue
		}
		result = append(result, positiongrpc.ToProto(pos))
		if query.limit > 0 && len(result) == query.limit {
			break
		}
	}
	return &tripv1.ListPositionsResponse{Positions: result}, nil
}
