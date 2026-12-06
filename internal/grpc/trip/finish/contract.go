package finish

import (
	"context"

	"github.com/google/uuid"

	domain "github.com/Penlk/avito-labs/internal/domain/trip"
)

type tripFinisher interface {
	Finish(ctx context.Context, id uuid.UUID) (domain.Trip, error)
}
