package get

import (
	"context"

	"github.com/google/uuid"

	"github.com/Penlk/avito-labs/internal/domain/position"
)

type positionLister interface {
	GetByTripId(ctx context.Context, tripId uuid.UUID) ([]position.Position, error)
}
