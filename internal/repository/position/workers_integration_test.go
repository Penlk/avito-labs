//go:build integration

package position_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Penlk/avito-labs/internal/gateway/push"
	pushv1 "github.com/Penlk/avito-labs/internal/generated/push/v1"
	transaction "github.com/Penlk/avito-labs/internal/infra/postgres/transaction"
	positionrepo "github.com/Penlk/avito-labs/internal/repository/position"
	triprepo "github.com/Penlk/avito-labs/internal/repository/trip"
	"github.com/Penlk/avito-labs/internal/usecase/position/create"
	"github.com/Penlk/avito-labs/internal/usecase/trip/finish"
	"github.com/Penlk/avito-labs/internal/worker/positions"
)

type singleTick struct{ ticks <-chan time.Time }

func (t singleTick) Ticks() <-chan time.Time { return t.ticks }
func (singleTick) Stop()                     {}

func TestScanSavePositionAndDispatch(t *testing.T) {
	pool := database(t)
	trips := triprepo.NewRepository(pool, queryTimeout)
	updated, stale := newTrip(t, trips), newTrip(t, trips)
	if _, err := pool.Exec(t.Context(), "UPDATE trips SET started_at = NOW() - INTERVAL '2 minutes'"); err != nil {
		t.Fatal(err)
	}
	queue, err := positions.NewQueue(10)
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	meter := noop.NewMeterProvider().Meter("test")
	tracer := tracenoop.NewTracerProvider().Tracer("test")
	ticks := make(chan time.Time, 1)
	ticks <- time.Now()
	close(ticks)
	scan, err := positions.NewScanner(trips, queue, positions.Options{
		CheckInterval: time.Second, StaleAfter: time.Minute,
		Ticker: singleTick{ticks},
	}, logger, meter, tracer)
	if err != nil {
		t.Fatal(err)
	}
	scan.Scan(t.Context())
	if queue.Len() != 2 {
		t.Fatalf("queued=%d; want two stale trips", queue.Len())
	}
	positionRepository := positionrepo.NewRepository(pool, queryTimeout)
	usecase := create.New(transaction.NewTxManager(pool, queryTimeout), positionRepository, trips, queue, noopEvents{})
	if _, err := usecase.Create(t.Context(), newPosition(t, updated.Id(), time.Now())); err != nil {
		t.Fatal(err)
	}
	requests := make(chan *pushv1.SendPushRequest, 2)
	gateway := push.NewGateway(newPushClient(t, requests), time.Second)
	worker, err := positions.NewWorker(gateway, time.Second, logger, meter, tracer)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	worker.Work(ctx, queue)
	if len(requests) != 1 {
		t.Fatalf("push requests=%d; want only the trip without a new position", len(requests))
	}
	if request := <-requests; request.Data["trip_id"] != stale.Id().String() ||
		request.RecipientId != stale.DriverId().String() {
		t.Fatalf("unexpected request: %+v", request)
	}
}

func TestFinishCancelsQueuedPositionRequest(t *testing.T) {
	pool := database(t)
	trips := triprepo.NewRepository(pool, queryTimeout)
	completed, active := newTrip(t, trips), newTrip(t, trips)
	queue, err := positions.NewQueue(2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(queue.Close)
	if queue.TryAdd(t.Context(), completed) != positions.Queued ||
		queue.TryAdd(t.Context(), active) != positions.Queued {
		t.Fatal("tasks were not queued")
	}
	tx := transaction.NewTxManager(pool, queryTimeout)
	if _, err := finish.New(trips, trips, trips, tx, noopEvents{}, queue, noopPublisher{}).
		Finish(t.Context(), completed.Id()); err != nil {
		t.Fatal(err)
	}
	stored, err := trips.GetById(t.Context(), completed.Id())
	if err != nil || stored.State().String() != "completed" {
		t.Fatalf("trip was not completed: trip=%+v error=%v", stored, err)
	}
	requests := make(chan *pushv1.SendPushRequest, 2)
	gateway := push.NewGateway(newPushClient(t, requests), time.Second)
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	worker, err := positions.NewWorker(gateway, time.Second, logger,
		noop.NewMeterProvider().Meter("test"), tracenoop.NewTracerProvider().Tracer("test"))
	if err != nil {
		t.Fatal(err)
	}
	queue.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	worker.Work(ctx, queue)
	if len(requests) != 1 {
		t.Fatalf("push requests=%d; want only the active trip", len(requests))
	}
	if request := <-requests; request.Data["trip_id"] != active.Id().String() ||
		request.RecipientId != active.DriverId().String() {
		t.Fatalf("unexpected request: %+v", request)
	}
}

type pushService struct {
	pushv1.UnimplementedPushServiceServer
	requests chan<- *pushv1.SendPushRequest
}

func (s *pushService) SendPush(ctx context.Context, request *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	select {
	case s.requests <- request:
		return &pushv1.SendPushResponse{MessageId: "accepted", AcceptedAt: timestamppb.Now()}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func newPushClient(t *testing.T, requests chan<- *pushv1.SendPushRequest) pushv1.PushServiceClient {
	t.Helper()
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer()
	pushv1.RegisterPushServiceServer(server, &pushService{requests: requests})
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		if err := listener.Close(); err != nil {
			t.Error(err)
		}
		if err := <-served; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Error(err)
		}
	})
	conn, err := grpc.NewClient("passthrough:///push-test",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	return pushv1.NewPushServiceClient(conn)
}
