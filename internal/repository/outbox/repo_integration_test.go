//go:build integration

package outbox_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	domain "github.com/Penlk/avito-labs/internal/domain/outbox"
	"github.com/Penlk/avito-labs/internal/domain/trip"
	transaction "github.com/Penlk/avito-labs/internal/infra/postgres/transaction"
	"github.com/Penlk/avito-labs/internal/infra/retry"
	repository "github.com/Penlk/avito-labs/internal/repository/outbox"
	triprepo "github.com/Penlk/avito-labs/internal/repository/trip"
	"github.com/Penlk/avito-labs/internal/usecase/trip/finish"
	worker "github.com/Penlk/avito-labs/internal/worker/outbox"
)

const queryTimeout = 3 * time.Second

type noopEvents struct{}

func (noopEvents) Completed(context.Context, uuid.UUID)           {}
func (noopEvents) Cancel(uuid.UUID)                               {}
func (noopEvents) Published(context.Context, domain.Event, error) {}

type publishFunc func(context.Context, domain.Event) error

func (f publishFunc) PublishEvent(ctx context.Context, event domain.Event) error {
	return f(ctx, event)
}

func createActive(t *testing.T, pool *pgxpool.Pool) trip.Trip {
	t.Helper()
	value, err := triprepo.NewRepository(pool, queryTimeout).Create(t.Context(), newTrip(t, uuid.New()))
	if err != nil {
		t.Fatal(err)
	}
	return value
}

func TestFinishOutboxAtomicCommit(t *testing.T) {
	pool := database(t)
	trips := triprepo.NewRepository(pool, queryTimeout)
	repo := repository.NewRepository(pool, queryTimeout)
	value := createActive(t, pool)
	usecase := finish.New(trips, trips, trips, transaction.NewTxManager(pool, queryTimeout), noopEvents{}, noopEvents{}, repo)
	if _, err := usecase.Finish(t.Context(), value.Id()); err != nil {
		t.Fatal(err)
	}
	var status string
	var count int
	var id uuid.UUID
	var body []byte
	err := pool.QueryRow(t.Context(), `SELECT t.status,(SELECT count(*) FROM trip_status_history WHERE trip_id=t.id),e.id,e.payload
 FROM trips t JOIN outbox_events e ON e.aggregate_id=t.id WHERE t.id=$1`, value.Id()).Scan(&status, &count, &id, &body)
	if err != nil {
		t.Fatal(err)
	}
	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatal(err)
	}
	if status != "completed" || count != 1 || payload["event_id"] != id.String() || payload["trip_id"] != value.Id().String() {
		t.Fatalf("invalid committed event: status=%s history=%d payload=%s", status, count, body)
	}
	if _, err := usecase.Finish(t.Context(), value.Id()); !errors.Is(err, trip.ErrTripCompleted) {
		t.Fatalf("repeat finish: %v", err)
	}
	if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM outbox_events`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("duplicate event: %d %v", count, err)
	}
}

type failingWriter struct{ *repository.Repository }

func (r failingWriter) AddTripCompleted(ctx context.Context, value trip.Trip) error {
	if err := r.Repository.AddTripCompleted(ctx, value); err != nil {
		return err
	}
	return errors.New("fail after outbox insert")
}

func TestFinishOutboxRollback(t *testing.T) {
	pool := database(t)
	trips := triprepo.NewRepository(pool, queryTimeout)
	repo := repository.NewRepository(pool, queryTimeout)
	value := createActive(t, pool)
	completed := value
	if err := completed.Finish(time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := repo.AddTripCompleted(t.Context(), completed); err == nil {
		t.Fatal("outbox accepted insertion without transaction")
	}
	usecase := finish.New(trips, trips, trips, transaction.NewTxManager(pool, queryTimeout), noopEvents{}, noopEvents{}, failingWriter{repo})
	if _, err := usecase.Finish(t.Context(), value.Id()); err == nil {
		t.Fatal("expected rollback")
	}
	current, err := trips.GetById(t.Context(), value.Id())
	if err != nil || current.State() != (trip.ActiveState{}) {
		t.Fatalf("trip was not rolled back: %v %v", current, err)
	}
	var count int
	if err := pool.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM outbox_events)+(SELECT count(*) FROM trip_status_history)`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("partial writes: count=%d err=%v", count, err)
	}
}

func insertEvent(t *testing.T, pool *pgxpool.Pool, aggregate uuid.UUID, created time.Time) uuid.UUID {
	t.Helper()
	id := uuid.New()
	_, err := pool.Exec(t.Context(), `INSERT INTO outbox_events(id,aggregate_type,aggregate_id,event_type,payload,created_at)
 VALUES($1,'trip',$2,'trip.completed','{}',$3)`, id, aggregate, created)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func newWorker(t *testing.T, pool *pgxpool.Pool, publisher publishFunc, batch int) *worker.Worker {
	t.Helper()
	backoff, err := retry.New(retry.Config{MaxAttempts: 3, Initial: time.Hour, Max: time.Hour, Multiplier: 2})
	if err != nil {
		t.Fatal(err)
	}
	value, err := worker.New(repository.NewRepository(pool, queryTimeout), transaction.NewTxManager(pool, 10*time.Second), publisher, backoff, noopEvents{}, worker.Options{PollInterval: time.Second, BatchSize: batch, BatchTimeout: 10 * time.Second}, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	return value
}

func TestOutboxFailurePreservesOrder(t *testing.T) {
	pool := database(t)
	aggregate := uuid.New()
	start := time.Now().Add(-time.Hour)
	first := insertEvent(t, pool, aggregate, start)
	second := insertEvent(t, pool, aggregate, start.Add(time.Second))
	offline := true
	var sent []uuid.UUID
	publisher := newWorker(t, pool, func(_ context.Context, event domain.Event) error {
		sent = append(sent, event.ID)
		if offline {
			return errors.New("broker offline")
		}
		return nil
	}, 10)
	if err := publisher.Poll(t.Context()); err != nil {
		t.Fatal(err)
	}
	var attempts int
	var cause string
	var next time.Time
	var unpublished bool
	err := pool.QueryRow(t.Context(), `SELECT attempts,last_error,next_attempt_at,published_at IS NULL FROM outbox_events WHERE id=$1`, first).Scan(&attempts, &cause, &next, &unpublished)
	if err != nil || attempts != 1 || cause != "broker offline" || !unpublished || !next.After(time.Now()) {
		t.Fatalf("failed event lost: attempts=%d cause=%s unpublished=%t err=%v", attempts, cause, unpublished, err)
	}
	if err := publisher.Poll(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(sent) != 1 {
		t.Fatal("newer event overtook an older retry")
	}
	if count, age, err := repository.NewRepository(pool, queryTimeout).Stats(t.Context()); err != nil || count != 2 || age <= 0 {
		t.Fatalf("pending stats: count=%d age=%v error=%v", count, age, err)
	}
	offline = false
	if _, err := pool.Exec(t.Context(), `UPDATE outbox_events SET next_attempt_at=clock_timestamp() WHERE id=$1`, first); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := publisher.Poll(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if len(sent) != 3 || sent[0] != first || sent[1] != first || sent[2] != second {
		t.Fatalf("incorrect order: %v", sent)
	}
	repo := repository.NewRepository(pool, queryTimeout)
	if pending, age, err := repo.Stats(t.Context()); err != nil || pending != 0 || age != 0 {
		t.Fatalf("stats: %d %v %v", pending, age, err)
	}
}

func TestParallelPublishersSkipLocked(t *testing.T) {
	for _, sameAggregate := range []bool{false, true} {
		t.Run(map[bool]string{true: "same trip stays ordered", false: "different trips run concurrently"}[sameAggregate], func(t *testing.T) {
			pool := database(t)
			aggregate := uuid.New()
			start := time.Now().Add(-time.Hour)
			first := insertEvent(t, pool, aggregate, start)
			if !sameAggregate {
				aggregate = uuid.New()
			}
			second := insertEvent(t, pool, aggregate, start.Add(time.Second))
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			started := make(chan uuid.UUID, 1)
			release := make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			t.Cleanup(unblock)
			a := newWorker(t, pool, func(ctx context.Context, event domain.Event) error {
				started <- event.ID
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}, 1)
			done := make(chan error, 1)
			go func() { done <- a.Poll(ctx) }()
			select {
			case id := <-started:
				if id != first {
					t.Fatalf("first picked %s", id)
				}
			case err := <-done:
				t.Fatalf("first stopped before publishing: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			var sent []uuid.UUID
			b := newWorker(t, pool, func(_ context.Context, event domain.Event) error { sent = append(sent, event.ID); return nil }, 1)
			if err := b.Poll(ctx); err != nil {
				t.Fatal(err)
			}
			if sameAggregate && len(sent) != 0 {
				t.Fatal("later event bypassed a locked predecessor")
			}
			if !sameAggregate && (len(sent) != 1 || sent[0] != second) {
				t.Fatalf("SKIP LOCKED failed: %v", sent)
			}
			unblock()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if sameAggregate {
				if err := b.Poll(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if len(sent) != 1 || sent[0] != second {
				t.Fatalf("duplicate or reordered delivery: %v", sent)
			}
			var count int
			if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox_events WHERE published_at IS NOT NULL`).Scan(&count); err != nil || count != 2 {
				t.Fatalf("published=%d error=%v", count, err)
			}
		})
	}
}

func TestPollCancellationKeepsCommittedEvents(t *testing.T) {
	pool := database(t)
	start := time.Now().Add(-time.Hour)
	ids := []uuid.UUID{
		insertEvent(t, pool, uuid.New(), start),
		insertEvent(t, pool, uuid.New(), start.Add(time.Second)),
		insertEvent(t, pool, uuid.New(), start.Add(2*time.Second)),
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := map[uuid.UUID]int{}
	total := 0
	publisher := newWorker(t, pool, func(_ context.Context, event domain.Event) error {
		total++
		calls[event.ID]++
		if total == 2 {
			cancel()
			return context.Canceled
		}
		return nil
	}, 3)
	if err := publisher.Poll(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("first poll: %v", err)
	}
	var published int
	if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM outbox_events WHERE published_at IS NOT NULL`).Scan(&published); err != nil || published != 1 {
		t.Fatalf("committed progress lost: published=%d err=%v", published, err)
	}
	if err := publisher.Poll(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM outbox_events WHERE published_at IS NOT NULL`).Scan(&published); err != nil || published != 3 {
		t.Fatalf("remaining events not published: published=%d err=%v", published, err)
	}
	if calls[ids[0]] != 1 || calls[ids[1]] != 2 || calls[ids[2]] != 1 {
		t.Fatalf("already committed event was resent: %v", calls)
	}
}

func TestDueRetriesDoNotStarveOtherTrips(t *testing.T) {
	pool := database(t)
	start := time.Now().Add(-time.Hour)
	first := insertEvent(t, pool, uuid.New(), start)
	second := insertEvent(t, pool, uuid.New(), start.Add(time.Second))
	var sent []uuid.UUID
	publisher := newWorker(t, pool, func(_ context.Context, event domain.Event) error {
		sent = append(sent, event.ID)
		return errors.New("broker unavailable")
	}, 1)
	if err := publisher.Poll(t.Context()); err != nil {
		t.Fatal(err)
	}
	// The failed oldest event becomes due again, after the untouched second event.
	if _, err := pool.Exec(t.Context(), `UPDATE outbox_events SET next_attempt_at=clock_timestamp() WHERE id=$1`, first); err != nil {
		t.Fatal(err)
	}
	if err := publisher.Poll(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(sent) != 2 || sent[0] != first || sent[1] != second {
		t.Fatalf("old retry starved a different trip: %v", sent)
	}
	var attempts int
	if err := pool.QueryRow(t.Context(), `SELECT sum(attempts) FROM outbox_events`).Scan(&attempts); err != nil || attempts != 2 {
		t.Fatalf("failed attempts lost: %d %v", attempts, err)
	}
}
