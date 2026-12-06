package create

import (
	"context"

	domain "github.com/Penlk/avito-labs/internal/domain/trip"
)

type tripCreator interface {
	Create(ctx context.Context, trip domain.Trip) (domain.Trip, error)
}
