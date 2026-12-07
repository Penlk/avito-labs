//go:build integration

package trip_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Penlk/avito-labs/internal/consumer/tripcommands"
	domain "github.com/Penlk/avito-labs/internal/domain/trip"
	transaction "github.com/Penlk/avito-labs/internal/infra/postgres/transaction"
	commandrepo "github.com/Penlk/avito-labs/internal/repository/processedcommand"
	repository "github.com/Penlk/avito-labs/internal/repository/trip"
	"github.com/Penlk/avito-labs/internal/usecase/trip/create"
)

type commandEvents struct {
	t         *testing.T
	pool      *pgxpool.Pool
	commandID uuid.UUID
	created   atomic.Int64
}

func (e *commandEvents) Created(ctx context.Context, id uuid.UUID) {
	e.t.Helper()
	var committed bool
	err := e.pool.QueryRow(ctx, `SELECT
		EXISTS (SELECT 1 FROM processed_commands WHERE command_id=$1 AND trip_id=$2)
		AND EXISTS (SELECT 1 FROM trips WHERE id=$2)
		AND EXISTS (SELECT 1 FROM trip_status_history WHERE trip_id=$2)`, e.commandID, id).Scan(&committed)
	if err != nil || !committed {
		e.t.Errorf("creation reported before all records committed: committed=%t err=%v", committed, err)
	}
	e.created.Add(1)
}

func TestCreateCommandLifecycle(t *testing.T) {
	pool := database(t)
	repo := repository.NewRepository(pool, 3*time.Second)
	commands := commandrepo.NewRepository(pool, 3*time.Second)
	tx := transaction.NewTxManager(pool, 3*time.Second)
	commandID := uuid.New()
	if err := commands.Lock(t.Context(), commandID); err == nil {
		t.Fatal("command lock was accepted outside a transaction")
	}
	events := &commandEvents{t: t, pool: pool, commandID: commandID}
	usecase := create.NewCommand(create.New(repo, repo, tx, events), commands)
	value := newTrip(t, uuid.New())
	first, err := usecase.Create(t.Context(), commandID, value)
	if err != nil || first.TripID != value.Id() || first.Duplicate {
		t.Fatalf("first command: result=%+v err=%v", first, err)
	}
	repeated := newTrip(t, value.DriverId())
	second, err := usecase.Create(t.Context(), commandID, repeated)
	if err != nil || second.TripID != first.TripID || !second.Duplicate {
		t.Fatalf("duplicate command: result=%+v err=%v", second, err)
	}
	assertCounts(t, pool, value.Id(), 1, 1)
	assertCounts(t, pool, repeated.Id(), 0, 0)
	tripID, found, err := commands.GetTripID(t.Context(), commandID)
	if err != nil || !found || tripID != value.Id() || events.created.Load() != 1 {
		t.Fatalf("inbox or telemetry incorrect: trip=%s found=%t created=%d err=%v", tripID, found, events.created.Load(), err)
	}
	conflictID := uuid.New()
	if _, err := usecase.Create(t.Context(), conflictID, newTrip(t, value.DriverId())); !errors.Is(err, domain.ErrDriverBusy) {
		t.Fatalf("new command for busy driver: %v", err)
	}
	if _, found, err := commands.GetTripID(t.Context(), conflictID); err != nil || found {
		t.Fatalf("failed command was recorded: found=%t err=%v", found, err)
	}
	if events.created.Load() != 1 {
		t.Fatal("duplicate or failed command incremented trip creation counter")
	}
}

type failingCommandRepository struct {
	*commandrepo.Repository
	failure error
}

func (r failingCommandRepository) Add(ctx context.Context, commandID, tripID uuid.UUID) error {
	if err := r.Repository.Add(ctx, commandID, tripID); err != nil {
		return err
	}
	return r.failure
}

func TestCreateCommandRollsBackAllRecords(t *testing.T) {
	pool := database(t)
	repo := repository.NewRepository(pool, 3*time.Second)
	commands := commandrepo.NewRepository(pool, 3*time.Second)
	tx := transaction.NewTxManager(pool, 3*time.Second)
	commandID := uuid.New()
	events := &commandEvents{t: t, pool: pool, commandID: commandID}
	creator := create.New(repo, repo, tx, events)
	failure := errors.New("fail after all three inserts")
	failing := create.NewCommand(creator, failingCommandRepository{Repository: commands, failure: failure})
	value := newTrip(t, uuid.New())
	if _, err := failing.Create(t.Context(), commandID, value); !errors.Is(err, failure) {
		t.Fatalf("expected rollback: %v", err)
	}
	assertCounts(t, pool, value.Id(), 0, 0)
	if _, found, err := commands.GetTripID(t.Context(), commandID); err != nil || found {
		t.Fatalf("inbox insert survived rollback: found=%t err=%v", found, err)
	}
	if events.created.Load() != 0 {
		t.Fatal("rolled back transaction reported a created trip")
	}
	// Retrying proves that rollback also released the transaction-scoped command lock.
	result, err := create.NewCommand(creator, commands).Create(t.Context(), commandID, value)
	if err != nil || result.Duplicate || result.TripID != value.Id() || events.created.Load() != 1 {
		t.Fatalf("retry after rollback: result=%+v created=%d err=%v", result, events.created.Load(), err)
	}
}

func TestCreateCommandConcurrentDuplicate(t *testing.T) {
	pool := database(t)
	repo := repository.NewRepository(pool, 3*time.Second)
	commands := commandrepo.NewRepository(pool, 3*time.Second)
	tx := transaction.NewTxManager(pool, 3*time.Second)
	commandID := uuid.New()
	events := &commandEvents{t: t, pool: pool, commandID: commandID}
	usecase := create.NewCommand(create.New(repo, repo, tx, events), commands)
	type outcome struct {
		result create.CommandResult
		err    error
	}
	start, results := make(chan struct{}), make(chan outcome, 2)
	for range 2 {
		// Different drivers ensure the command lock, rather than the driver constraint, handles the race.
		value := newTrip(t, uuid.New())
		go func() {
			<-start
			result, err := usecase.Create(t.Context(), commandID, value)
			results <- outcome{result: result, err: err}
		}()
	}
	close(start)
	var tripID uuid.UUID
	duplicates := 0
	for range 2 {
		got := <-results
		if got.err != nil {
			t.Error(got.err)
			continue
		}
		if tripID != uuid.Nil && tripID != got.result.TripID {
			t.Error("concurrent deliveries created different trips")
		}
		tripID = got.result.TripID
		if got.result.Duplicate {
			duplicates++
		}
	}
	var trips, history, inbox int
	err := pool.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM trips),
		(SELECT count(*) FROM trip_status_history), (SELECT count(*) FROM processed_commands)`).Scan(&trips, &history, &inbox)
	if err != nil || trips != 1 || history != 1 || inbox != 1 || duplicates != 1 || events.created.Load() != 1 {
		t.Fatalf("concurrent command: trips=%d history=%d inbox=%d duplicates=%d created=%d err=%v",
			trips, history, inbox, duplicates, events.created.Load(), err)
	}
}

func TestTripCommandHandlerTransaction(t *testing.T) {
	pool := database(t)
	repo := repository.NewRepository(pool, 3*time.Second)
	commands := commandrepo.NewRepository(pool, 3*time.Second)
	tx := transaction.NewTxManager(pool, 3*time.Second)
	commandID := uuid.New()
	events := &commandEvents{t: t, pool: pool, commandID: commandID}
	handler := tripcommands.New(create.NewCommand(create.New(repo, repo, tx, events), commands), nil)
	body, err := json.Marshal(map[string]any{
		"command_id": commandID, "driver_id": uuid.New(), "user_id": uuid.New(), "price": 1000,
		"start_point": map[string]float64{"latitude": 55, "longitude": 37},
		"end_point":   map[string]float64{"latitude": 56, "longitude": 38}, "issued_at": time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := handler.Handle(t.Context(), &kgo.Record{Value: body}); err != nil {
			t.Fatal(err)
		}
	}
	tripID, found, err := commands.GetTripID(t.Context(), commandID)
	if err != nil || !found || events.created.Load() != 1 {
		t.Fatalf("handler did not persist an idempotent command: found=%t created=%d err=%v", found, events.created.Load(), err)
	}
	assertCounts(t, pool, tripID, 1, 1)
}
