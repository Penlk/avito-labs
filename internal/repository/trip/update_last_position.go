package trip

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Masterminds/squirrel"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	transaction "github.com/Penlk/avito-labs/internal/infra/postgres/transaction"
	"github.com/Penlk/avito-labs/internal/usecase/position/create"
)

func (r *Repository) UpdateLastPositionAt(ctx context.Context, tripID uuid.UUID, recordedAt time.Time) (time.Time, error) {
	ctx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()

	query, args, err := squirrel.Update("trips").
		Set("last_position_at", squirrel.Expr("GREATEST(last_position_at, ?)", recordedAt)).
		Set("updated_at", squirrel.Expr("now()")).
		Where(squirrel.Eq{"id": tripID, statusColumn: "active"}).
		PlaceholderFormat(squirrel.Dollar).
		Suffix("RETURNING " + "last_position_at").
		ToSql()
	if err != nil {
		return time.Time{}, fmt.Errorf("build update last position query: %w", err)
	}

	var lastPositionAt time.Time
	err = transaction.Executor(ctx, r.pool).QueryRow(ctx, query, args...).Scan(&lastPositionAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, fmt.Errorf("update trip last position: %w: %w", create.ErrTripNotUpdated, err)
	}
	if err != nil {
		return time.Time{}, fmt.Errorf("update trip last position: %w", err)
	}

	return lastPositionAt, nil
}
