package processedcommand

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Masterminds/squirrel"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	transaction "github.com/Penlk/avito-labs/internal/infra/postgres/transaction"
)

type Repository struct {
	pool         *pgxpool.Pool
	queryTimeout time.Duration
}

func NewRepository(pool *pgxpool.Pool, queryTimeout time.Duration) *Repository {
	return &Repository{pool: pool, queryTimeout: queryTimeout}
}

func (r *Repository) Lock(ctx context.Context, commandID uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	executor := transaction.Executor(ctx, r.pool)
	if _, ok := executor.(pgx.Tx); !ok {
		return errors.New("command lock requires a transaction")
	}
	query, args, err := squirrel.Select().
		Column(squirrel.Expr("pg_advisory_xact_lock(hashtextextended(?, 0))", "trip-command:"+commandID.String())).
		PlaceholderFormat(squirrel.Dollar).
		ToSql()
	if err != nil {
		return fmt.Errorf("build lock command query: %w", err)
	}
	_, err = executor.Exec(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("lock command %s: %w", commandID, err)
	}
	return nil
}

func (r *Repository) GetTripID(ctx context.Context, commandID uuid.UUID) (uuid.UUID, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	query, args, err := squirrel.Select("trip_id").
		From("processed_commands").
		Where(squirrel.Eq{"command_id": commandID}).
		PlaceholderFormat(squirrel.Dollar).
		ToSql()
	if err != nil {
		return uuid.Nil, false, fmt.Errorf("build get command query: %w", err)
	}
	var tripID uuid.UUID
	err = transaction.Executor(ctx, r.pool).QueryRow(ctx, query, args...).Scan(&tripID)
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, false, nil
	}
	if err != nil {
		return uuid.Nil, false, fmt.Errorf("get command %s: %w", commandID, err)
	}
	return tripID, true, nil
}

func (r *Repository) Add(ctx context.Context, commandID, tripID uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	query, args, err := squirrel.Insert("processed_commands").
		Columns("command_id", "trip_id").
		Values(commandID, tripID).
		PlaceholderFormat(squirrel.Dollar).
		ToSql()
	if err != nil {
		return fmt.Errorf("build insert command query: %w", err)
	}
	_, err = transaction.Executor(ctx, r.pool).Exec(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("insert command %s: %w", commandID, err)
	}
	return nil
}
