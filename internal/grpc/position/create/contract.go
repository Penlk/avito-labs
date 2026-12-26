package create

import (
	"context"

	"github.com/Penlk/avito-labs/internal/domain/position"
)

type positionCreator interface {
	Create(ctx context.Context, pos position.Position) (position.Position, error)
}
