package get

import (
	"context"

	"github.com/google/uuid"

	domain "github.com/Penlk/avito-labs/internal/domain/trip"
)

type tripGetter interface {
	Get(ctx context.Context, id uuid.UUID) (domain.Trip, error)
}
