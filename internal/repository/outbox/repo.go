package outbox

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	domain "github.com/Penlk/avito-labs/internal/domain/outbox"
	"github.com/Penlk/avito-labs/internal/domain/trip"
	transaction "github.com/Penlk/avito-labs/internal/infra/postgres/transaction"
)

type Repository struct {
	pool    *pgxpool.Pool
	timeout time.Duration
}

func NewRepository(pool *pgxpool.Pool, timeout time.Duration) *Repository {
	return &Repository{pool: pool, timeout: timeout}
}

func (r *Repository) AddTripCompleted(ctx context.Context, value trip.Trip) error {
	event, err := domain.NewTripCompleted(value)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	executor := transaction.Executor(ctx, r.pool)
	if _, ok := executor.(pgx.Tx); !ok {
		return errors.New("outbox insertion requires a transaction")
	}
	_, err = executor.Exec(ctx, `INSERT INTO outbox_events
 (id, aggregate_type, aggregate_id, event_type, payload, created_at)
 VALUES ($1,$2,$3,$4,$5,$6)`, event.ID, event.AggregateType, event.AggregateID, event.Type, event.Payload, event.CreatedAt)
	if err != nil {
		return fmt.Errorf("insert outbox event: %w", err)
	}
	return nil
}

// Pending locks the earliest unpublished event of each aggregate until commit.
func (r *Repository) Pending(ctx context.Context, limit int) ([]domain.Event, error) {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	executor := transaction.Executor(ctx, r.pool)
	if _, ok := executor.(pgx.Tx); !ok {
		return nil, errors.New("outbox selection requires a transaction")
	}
	rows, err := executor.Query(ctx, `SELECT e.id, e.aggregate_type, e.aggregate_id,
 e.event_type, e.payload, e.created_at, e.attempts
 FROM outbox_events e
 WHERE e.published_at IS NULL AND e.next_attempt_at <= clock_timestamp()
 AND NOT EXISTS (
   SELECT 1 FROM outbox_events earlier
   WHERE earlier.aggregate_type=e.aggregate_type AND earlier.aggregate_id=e.aggregate_id
     AND earlier.published_at IS NULL AND (earlier.created_at, earlier.id) < (e.created_at, e.id)
 )
 ORDER BY e.next_attempt_at, e.created_at, e.id
 LIMIT $1 FOR UPDATE OF e SKIP LOCKED`, limit)
	if err != nil {
		return nil, fmt.Errorf("select pending outbox events: %w", err)
	}
	defer rows.Close()
	events := make([]domain.Event, 0, limit)
	for rows.Next() {
		var event domain.Event
		if err := rows.Scan(&event.ID, &event.AggregateType, &event.AggregateID, &event.Type,
			&event.Payload, &event.CreatedAt, &event.Attempts); err != nil {
			return nil, fmt.Errorf("scan outbox event: %w", err)
		}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read outbox events: %w", err)
	}
	return events, nil
}

func (r *Repository) MarkPublished(ctx context.Context, id uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	_, err := transaction.Executor(ctx, r.pool).Exec(ctx,
		`UPDATE outbox_events SET published_at=clock_timestamp(), last_error=NULL WHERE id=$1`, id)
	if err != nil {
		return fmt.Errorf("mark outbox published: %w", err)
	}
	return nil
}

func (r *Repository) MarkFailed(ctx context.Context, id uuid.UUID, cause error, next time.Time) error {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	_, err := transaction.Executor(ctx, r.pool).Exec(ctx,
		`UPDATE outbox_events SET attempts=attempts+1, last_error=$2, next_attempt_at=$3 WHERE id=$1`, id, cause.Error(), next)
	if err != nil {
		return fmt.Errorf("mark outbox failed: %w", err)
	}
	return nil
}

func (r *Repository) Stats(ctx context.Context) (int64, float64, error) {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	var pending int64
	var age float64
	err := r.pool.QueryRow(ctx, `SELECT count(*),
 COALESCE(GREATEST(0, EXTRACT(EPOCH FROM clock_timestamp()-min(created_at))),0)::double precision
 FROM outbox_events WHERE published_at IS NULL`).Scan(&pending, &age)
	if err != nil {
		return 0, 0, fmt.Errorf("outbox statistics: %w", err)
	}
	return pending, age, nil
}
