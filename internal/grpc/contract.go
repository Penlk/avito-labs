//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package grpc

import (
	"context"

	"github.com/google/uuid"

	"github.com/Penlk/avito-labs/internal/domain/position"
	domain "github.com/Penlk/avito-labs/internal/domain/trip"
)

type tripCreator interface {
	Create(ctx context.Context, trip domain.Trip) (domain.Trip, error)
}

type tripGetter interface {
	Get(ctx context.Context, id uuid.UUID) (domain.Trip, error)
}

type tripFinisher interface {
	Finish(ctx context.Context, id uuid.UUID) (domain.Trip, error)
}

type positionCreator interface {
	Create(ctx context.Context, pos position.Position) (position.Position, error)
}

type positionLister interface {
	GetByTripId(ctx context.Context, tripId uuid.UUID) ([]position.Position, error)
}
