package container

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/Penlk/avito-labs/internal/consumer/tripcommands"
)

type commandConsumerStub struct {
	polled    atomic.Bool
	committed atomic.Bool
}

func (c *commandConsumerStub) Poll(ctx context.Context) kgo.Fetches {
	if c.polled.CompareAndSwap(false, true) {
		record := &kgo.Record{Topic: "test", Partition: 0, Offset: 0}
		partitions := []kgo.FetchPartition{{Partition: 0, Records: []*kgo.Record{record}}}
		return kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: "test", Partitions: partitions}}}}
	}
	<-ctx.Done()
	return kgo.NewErrFetch(ctx.Err())
}

func (c *commandConsumerStub) Commit(ctx context.Context, _ ...*kgo.Record) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.committed.Store(true)
	return nil
}

func (*commandConsumerStub) AllowRebalance() {}

func (*commandConsumerStub) Rewind(kgo.Fetches) {}

type commandHandlerFunc func(context.Context, *kgo.Record) error

func (f commandHandlerFunc) Handle(ctx context.Context, record *kgo.Record) error {
	return f(ctx, record)
}

type commandDLQStub struct{}

func (commandDLQStub) Publish(_ context.Context, _ *kgo.Record, _ string, cause error) error {
	return cause
}

func installCommandRunner(t *testing.T, app *Container, handler commandHandlerFunc) *commandConsumerStub {
	t.Helper()
	broker := &commandConsumerStub{}
	app.Logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	runner, err := tripcommands.NewRunner(t.Context(), broker, handler, commandDLQStub{}, nil, tripcommands.RunnerOptions{
		Workers: 1, BatchTimeout: time.Minute, FetchRetryDelay: time.Millisecond,
	}, app.Logger, noop.NewTracerProvider().Tracer("test"))
	if err != nil {
		t.Fatal(err)
	}
	app.commandRunner = runner
	return broker
}

func TestCloseDrainsTripCommandConsumer(t *testing.T) {
	app := servingContainer(t)
	started, release, shutdown := make(chan struct{}), make(chan struct{}), make(chan struct{}, 1)
	broker := installCommandRunner(t, app, func(ctx context.Context, _ *kgo.Record) error {
		close(started)
		select {
		case <-release:
			return ctx.Err()
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	app.Server.RegisterOnShutdown(func() {
		select {
		case shutdown <- struct{}{}:
		default:
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	served := make(chan error, 1)
	go func() { served <- app.Serve(ctx) }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("trip command consumer did not start with the servers")
	}
	closed := make(chan error, 1)
	go func() { closed <- app.Close(ctx) }()
	select {
	case <-shutdown:
	case <-ctx.Done():
		t.Fatal("shutdown did not start")
	}
	select {
	case err := <-closed:
		t.Fatalf("shutdown did not wait for the in-flight command: %v", err)
	default:
	}
	close(release)
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("shutdown did not finish after command processing")
	}
	if !broker.committed.Load() {
		t.Fatal("in-flight command was not committed during graceful shutdown")
	}
	cancel()
	if err := <-served; err != nil {
		t.Fatal(err)
	}
}

func TestCloseCancelsTripCommandsAtDeadline(t *testing.T) {
	app := servingContainer(t)
	started, canceled := make(chan struct{}), make(chan struct{})
	broker := installCommandRunner(t, app, func(ctx context.Context, _ *kgo.Record) error {
		close(started)
		<-ctx.Done()
		close(canceled)
		return ctx.Err()
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	served := make(chan error, 1)
	go func() { served <- app.Serve(ctx) }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("trip command consumer did not start")
	}
	shutdownCtx, finish := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer finish()
	if err := app.Close(shutdownCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected shutdown deadline, got %v", err)
	}
	select {
	case <-canceled:
	case <-ctx.Done():
		t.Fatal("shutdown deadline did not cancel command processing")
	}
	select {
	case <-app.commandsDone:
	case <-ctx.Done():
		t.Fatal("consumer did not exit after forced cancellation")
	}
	if broker.committed.Load() {
		t.Fatal("canceled command was committed")
	}
	cancel()
	if err := <-served; err != nil {
		t.Fatal(err)
	}
}
