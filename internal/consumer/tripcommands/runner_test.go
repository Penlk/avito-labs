package tripcommands_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/mock/gomock"

	"github.com/Penlk/avito-labs/internal/consumer/tripcommands"
)

const commandsTopic = "trip.commands.test"

func partitionRecords(partition int32, count int) []*kgo.Record {
	records := make([]*kgo.Record, count)
	for i := range records {
		records[i] = &kgo.Record{Topic: commandsTopic, Partition: partition, Offset: int64(i)}
	}
	return records
}

func TestRunnerDLQSuccessContinuesPartition(t *testing.T) {
	ctrl := gomock.NewController(t)
	broker, handler := NewMockrecordConsumer(ctrl), NewMockrecordHandler(ctrl)
	dlq, observer := NewMockdeadLetterPublisher(ctrl), NewMockcommandObserver(ctrl)
	var logs bytes.Buffer
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() {
		if err := provider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Error(err)
		}
	})
	runner, err := tripcommands.NewRunner(t.Context(), broker, handler, dlq, observer, tripcommands.RunnerOptions{
		Workers: 1, BatchTimeout: time.Second, FetchRetryDelay: time.Millisecond,
	}, slog.New(slog.NewJSONHandler(&logs, nil)), provider.Tracer("test"))
	if err != nil {
		t.Fatal(err)
	}
	defer runner.Stop()
	records := partitionRecords(0, 3)
	broker.EXPECT().Poll(gomock.Any()).Return(fetchedRecords(records))
	failure := fmt.Errorf("%w: malformed JSON", tripcommands.ErrInvalidCommand)
	first := handler.EXPECT().Handle(gomock.Any(), records[0]).Return(nil)
	bad := handler.EXPECT().Handle(gomock.Any(), records[1]).Return(failure).After(first)
	var dlqContext trace.SpanContext
	sent := dlq.EXPECT().Publish(gomock.Any(), records[1], "invalid_command", failure).DoAndReturn(
		func(ctx context.Context, _ *kgo.Record, _ string, _ error) error {
			dlqContext = trace.SpanContextFromContext(ctx)
			if !trace.SpanFromContext(ctx).IsRecording() {
				t.Error("consume span ended before DLQ publication")
			}
			return nil
		}).After(bad)
	counted := observer.EXPECT().Consumed(gomock.Any(), "dlq").After(sent)
	next := handler.EXPECT().Handle(gomock.Any(), records[2]).Return(nil).After(counted)
	commit := broker.EXPECT().Commit(gomock.Any(), records[2]).DoAndReturn(func(context.Context, ...*kgo.Record) error {
		runner.Stop()
		return nil
	}).After(next)
	broker.EXPECT().AllowRebalance().After(commit)
	if err := runner.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(logs.Bytes(), []byte(`"level":"ERROR"`)) || !bytes.Contains(logs.Bytes(), []byte("sent to DLQ")) {
		t.Fatal("DLQ delivery was not logged at Error level")
	}
	spans := recorder.Ended()
	if len(spans) != 3 || !dlqContext.IsValid() || spans[1].SpanContext().SpanID() != dlqContext.SpanID() ||
		spans[1].Status().Code != codes.Error {
		t.Fatal("DLQ publication lost the command's error span")
	}
}

func TestRunnerRecoversAfterDLQFailureWithoutSkippingRecord(t *testing.T) {
	ctrl := gomock.NewController(t)
	broker, handler := NewMockrecordConsumer(ctrl), NewMockrecordHandler(ctrl)
	dlq, observer := NewMockdeadLetterPublisher(ctrl), NewMockcommandObserver(ctrl)
	runner, err := tripcommands.NewRunner(t.Context(), broker, handler, dlq, observer, tripcommands.RunnerOptions{
		Workers: 1, BatchTimeout: time.Second, FetchRetryDelay: time.Millisecond,
	}, slog.New(slog.NewJSONHandler(io.Discard, nil)), noop.NewTracerProvider().Tracer("test"))
	if err != nil {
		t.Fatal(err)
	}
	defer runner.Stop()
	records := partitionRecords(0, 2)
	fetches := fetchedRecords(records)
	handlerError, publishError := errors.New("database unavailable"), errors.New("broker unavailable")
	gomock.InOrder(
		broker.EXPECT().Poll(gomock.Any()).Return(fetches),
		handler.EXPECT().Handle(gomock.Any(), records[0]).Return(handlerError),
		dlq.EXPECT().Publish(gomock.Any(), records[0], "handler_error", handlerError).Return(publishError),
		broker.EXPECT().Rewind(fetches),
		broker.EXPECT().AllowRebalance(),
		broker.EXPECT().Poll(gomock.Any()).Return(fetches),
		handler.EXPECT().Handle(gomock.Any(), records[0]).Return(handlerError),
		dlq.EXPECT().Publish(gomock.Any(), records[0], "handler_error", handlerError).Return(nil),
		observer.EXPECT().Consumed(gomock.Any(), "dlq"),
		handler.EXPECT().Handle(gomock.Any(), records[1]).Return(nil),
		broker.EXPECT().Commit(gomock.Any(), records[1]).DoAndReturn(func(context.Context, ...*kgo.Record) error {
			runner.Stop()
			return nil
		}),
		broker.EXPECT().AllowRebalance(),
	)
	if err := runner.Run(t.Context()); err != nil {
		t.Fatalf("consumer did not recover after DLQ publication failure: %v", err)
	}
}

func fetchedRecords(partitions ...[]*kgo.Record) kgo.Fetches {
	result := make([]kgo.FetchPartition, len(partitions))
	for i, records := range partitions {
		result[i] = kgo.FetchPartition{Partition: records[0].Partition, Records: records}
	}
	return kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: commandsTopic, Partitions: result}}}}
}

func newRunner(t *testing.T, broker *MockrecordConsumer, handler *MockrecordHandler, workers int) *tripcommands.Runner {
	t.Helper()
	dlq := NewMockdeadLetterPublisher(gomock.NewController(t))
	dlq.EXPECT().Publish(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ *kgo.Record, _ string, cause error) error { return cause }).AnyTimes()
	runner, err := tripcommands.NewRunner(t.Context(), broker, handler, dlq, nil, tripcommands.RunnerOptions{
		Workers: workers, BatchTimeout: time.Minute, FetchRetryDelay: time.Millisecond,
	}, slog.New(slog.NewJSONHandler(io.Discard, nil)), noop.NewTracerProvider().Tracer("test"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(runner.Stop)
	return runner
}

func TestRunnerPartitionOrderAndConcurrency(t *testing.T) {
	ctrl := gomock.NewController(t)
	broker, handler := NewMockrecordConsumer(ctrl), NewMockrecordHandler(ctrl)
	runner := newRunner(t, broker, handler, 2)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	first := partitionRecords(0, 2)
	fetches := append(fetchedRecords(first[:1], partitionRecords(1, 2), partitionRecords(2, 2)), fetchedRecords(first[1:])...)
	broker.EXPECT().Poll(gomock.Any()).Return(fetches)
	entered, release := make(chan int32, 3), make(chan struct{})
	var active, completed atomic.Int64
	var mu sync.Mutex
	next := make(map[int32]int64)
	handler.EXPECT().Handle(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, record *kgo.Record) error {
			if active.Add(1) > 2 {
				t.Error("consumer exceeded its worker limit")
			}
			defer active.Add(-1)
			mu.Lock()
			if next[record.Partition] != record.Offset {
				t.Error("records in one partition were processed out of order")
			}
			mu.Unlock()
			if record.Offset == 0 {
				entered <- record.Partition
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			mu.Lock()
			next[record.Partition]++
			mu.Unlock()
			completed.Add(1)
			return nil
		}).Times(6)
	commit := broker.EXPECT().Commit(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, records ...*kgo.Record) error {
			if ctx.Err() != nil || completed.Load() != 6 {
				t.Error("batch committed before processing finished")
			}
			seen := make(map[int32]bool)
			for _, record := range records {
				if record.Offset != 1 || seen[record.Partition] {
					t.Error("commit did not contain exactly the last processed record of each partition")
				}
				seen[record.Partition] = true
			}
			runner.Stop()
			return nil
		})
	broker.EXPECT().AllowRebalance().After(commit)
	finished := make(chan error, 1)
	go func() { finished <- runner.Run(ctx) }()
	for range 2 {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("partitions did not run concurrently")
		}
	}
	if active.Load() != 2 {
		t.Fatal("two independent partitions were not processed in parallel")
	}
	close(release)
	select {
	case err := <-finished:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("consumer did not finish its batch")
	}
}

func TestRunnerDoesNotCommitPastFailedRecord(t *testing.T) {
	ctrl := gomock.NewController(t)
	broker, handler := NewMockrecordConsumer(ctrl), NewMockrecordHandler(ctrl)
	runner := newRunner(t, broker, handler, 2)
	first, second := partitionRecords(0, 3), partitionRecords(1, 1)
	fetches, replayed := fetchedRecords(first, second), fetchedRecords(first[1:])
	poll := broker.EXPECT().Poll(gomock.Any()).Return(fetches)
	failure := errors.New("command failed")
	gomock.InOrder(
		handler.EXPECT().Handle(gomock.Any(), first[0]).Return(nil),
		handler.EXPECT().Handle(gomock.Any(), first[1]).Return(failure),
		handler.EXPECT().Handle(gomock.Any(), first[1]).Return(nil),
		handler.EXPECT().Handle(gomock.Any(), first[2]).Return(nil),
	)
	handler.EXPECT().Handle(gomock.Any(), second[0]).Return(nil)
	commit := broker.EXPECT().Commit(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, records ...*kgo.Record) error {
			for _, record := range records {
				if record.Offset != 0 {
					t.Error("failed or unprocessed record was acknowledged")
				}
			}
			return nil
		}).After(poll)
	gomock.InOrder(
		commit,
		broker.EXPECT().Rewind(fetches),
		broker.EXPECT().AllowRebalance(),
		broker.EXPECT().Poll(gomock.Any()).Return(replayed),
		broker.EXPECT().Commit(gomock.Any(), first[2]).DoAndReturn(func(context.Context, ...*kgo.Record) error {
			runner.Stop()
			return nil
		}),
		broker.EXPECT().AllowRebalance(),
	)
	if err := runner.Run(t.Context()); err != nil {
		t.Fatalf("consumer did not resume from the failed record: %v", err)
	}
}

func TestRunnerRecoversAfterCommitFailure(t *testing.T) {
	ctrl := gomock.NewController(t)
	broker, handler := NewMockrecordConsumer(ctrl), NewMockrecordHandler(ctrl)
	runner := newRunner(t, broker, handler, 1)
	records := partitionRecords(0, 2)
	fetches := fetchedRecords(records)
	gomock.InOrder(
		broker.EXPECT().Poll(gomock.Any()).Return(fetches),
		handler.EXPECT().Handle(gomock.Any(), records[0]).Return(nil),
		handler.EXPECT().Handle(gomock.Any(), records[1]).Return(nil),
		broker.EXPECT().Commit(gomock.Any(), records[1]).Return(errors.New("broker unavailable")),
		broker.EXPECT().Rewind(fetches),
		broker.EXPECT().AllowRebalance(),
		broker.EXPECT().Poll(gomock.Any()).Return(fetches),
		handler.EXPECT().Handle(gomock.Any(), records[0]).Return(nil),
		handler.EXPECT().Handle(gomock.Any(), records[1]).Return(nil),
		broker.EXPECT().Commit(gomock.Any(), records[1]).DoAndReturn(func(context.Context, ...*kgo.Record) error {
			runner.Stop()
			return nil
		}),
		broker.EXPECT().AllowRebalance(),
	)
	if err := runner.Run(t.Context()); err != nil {
		t.Fatalf("consumer did not recover after offset commit failure: %v", err)
	}
}

func TestRunnerStopDrainsCurrentRecord(t *testing.T) {
	ctrl := gomock.NewController(t)
	broker, handler := NewMockrecordConsumer(ctrl), NewMockrecordHandler(ctrl)
	runner := newRunner(t, broker, handler, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	records := partitionRecords(0, 2)
	broker.EXPECT().Poll(gomock.Any()).Return(fetchedRecords(records))
	started, release := make(chan struct{}), make(chan struct{})
	handler.EXPECT().Handle(gomock.Any(), records[0]).DoAndReturn(func(ctx context.Context, _ *kgo.Record) error {
		close(started)
		select {
		case <-release:
			return ctx.Err()
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	commit := broker.EXPECT().Commit(gomock.Any(), records[0]).DoAndReturn(
		func(ctx context.Context, _ ...*kgo.Record) error {
			if ctx.Err() != nil {
				t.Error("graceful stop canceled the in-flight commit")
			}
			return ctx.Err()
		})
	broker.EXPECT().AllowRebalance().After(commit)
	finished := make(chan error, 1)
	go func() { finished <- runner.Run(ctx) }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("handler did not start")
	}
	runner.Stop()
	close(release)
	select {
	case err := <-finished:
		if err != nil {
			t.Fatalf("graceful stop failed: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("consumer did not drain its current record")
	}
}

func TestRunnerStopUnblocksPoll(t *testing.T) {
	ctrl := gomock.NewController(t)
	broker, handler := NewMockrecordConsumer(ctrl), NewMockrecordHandler(ctrl)
	runner := newRunner(t, broker, handler, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	started := make(chan struct{})
	broker.EXPECT().Poll(gomock.Any()).DoAndReturn(func(ctx context.Context) kgo.Fetches {
		close(started)
		<-ctx.Done()
		return kgo.NewErrFetch(ctx.Err())
	})
	broker.EXPECT().AllowRebalance()
	finished := make(chan error, 1)
	go func() { finished <- runner.Run(ctx) }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("poll did not start")
	}
	runner.Stop()
	select {
	case err := <-finished:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("stop did not unblock polling")
	}
}

func TestRunnerBatchDeadlineRewindsAndStartsFreshBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		broker, handler := NewMockrecordConsumer(ctrl), NewMockrecordHandler(ctrl)
		runner, err := tripcommands.NewRunner(t.Context(), broker, handler, NewMockdeadLetterPublisher(ctrl), nil, tripcommands.RunnerOptions{
			Workers: 1, BatchTimeout: time.Second, FetchRetryDelay: time.Millisecond,
		}, slog.New(slog.NewJSONHandler(io.Discard, nil)), noop.NewTracerProvider().Tracer("test"))
		if err != nil {
			t.Fatal(err)
		}
		defer runner.Stop()
		records := partitionRecords(0, 1)
		fetches := fetchedRecords(records)
		gomock.InOrder(
			broker.EXPECT().Poll(gomock.Any()).Return(fetches),
			handler.EXPECT().Handle(gomock.Any(), records[0]).DoAndReturn(func(ctx context.Context, _ *kgo.Record) error {
				<-ctx.Done()
				if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
					t.Error("batch did not respect its deadline")
				}
				return ctx.Err()
			}),
			broker.EXPECT().Rewind(fetches),
			broker.EXPECT().AllowRebalance(),
			broker.EXPECT().Poll(gomock.Any()).Return(fetches),
			handler.EXPECT().Handle(gomock.Any(), records[0]).DoAndReturn(func(ctx context.Context, _ *kgo.Record) error {
				if ctx.Err() != nil {
					t.Error("replayed batch received an expired context")
				}
				return ctx.Err()
			}),
			broker.EXPECT().Commit(gomock.Any(), records[0]).DoAndReturn(func(context.Context, ...*kgo.Record) error {
				runner.Stop()
				return nil
			}),
			broker.EXPECT().AllowRebalance(),
		)
		if err := runner.Run(t.Context()); err != nil {
			t.Fatalf("consumer stopped after batch timeout: %v", err)
		}
	})
}

func TestRunnerStopInterruptsRecoveryDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		broker, handler := NewMockrecordConsumer(ctrl), NewMockrecordHandler(ctrl)
		runner, err := tripcommands.NewRunner(t.Context(), broker, handler, NewMockdeadLetterPublisher(ctrl), nil, tripcommands.RunnerOptions{
			Workers: 1, BatchTimeout: time.Second, FetchRetryDelay: time.Hour,
		}, slog.New(slog.NewJSONHandler(io.Discard, nil)), noop.NewTracerProvider().Tracer("test"))
		if err != nil {
			t.Fatal(err)
		}
		defer runner.Stop()
		records := partitionRecords(0, 1)
		fetches := fetchedRecords(records)
		gomock.InOrder(
			broker.EXPECT().Poll(gomock.Any()).Return(fetches),
			handler.EXPECT().Handle(gomock.Any(), records[0]).Return(nil),
			broker.EXPECT().Commit(gomock.Any(), records[0]).Return(errors.New("broker unavailable")),
			broker.EXPECT().Rewind(fetches),
			broker.EXPECT().AllowRebalance(),
		)
		done := make(chan error, 1)
		started := time.Now()
		go func() { done <- runner.Run(t.Context()) }()
		synctest.Wait()
		runner.Stop()
		if err := <-done; err != nil || time.Since(started) != 0 {
			t.Fatalf("stop waited for recovery delay: elapsed=%v err=%v", time.Since(started), err)
		}
	})
}

func TestRunnerContinuesAfterFetchError(t *testing.T) {
	ctrl := gomock.NewController(t)
	broker, handler := NewMockrecordConsumer(ctrl), NewMockrecordHandler(ctrl)
	runner := newRunner(t, broker, handler, 1)
	records := partitionRecords(0, 1)
	gomock.InOrder(
		broker.EXPECT().Poll(gomock.Any()).Return(kgo.NewErrFetch(errors.New("broker unavailable"))),
		broker.EXPECT().Poll(gomock.Any()).Return(fetchedRecords(records)),
	)
	handler.EXPECT().Handle(gomock.Any(), records[0]).Return(nil)
	broker.EXPECT().Commit(gomock.Any(), records[0]).DoAndReturn(func(context.Context, ...*kgo.Record) error {
		runner.Stop()
		return nil
	})
	broker.EXPECT().AllowRebalance().Times(2)
	if err := runner.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
}
