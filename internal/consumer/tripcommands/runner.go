package tripcommands

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

type RunnerOptions struct {
	Workers         int
	BatchTimeout    time.Duration
	FetchRetryDelay time.Duration
}

type Runner struct {
	consumer  recordConsumer
	handler   recordHandler
	processor recordHandler
	options   RunnerOptions
	logger    *slog.Logger
	stopCtx   context.Context
	stop      context.CancelFunc
	dlq       deadLetterPublisher
	observer  commandObserver
}

func NewRunner(ctx context.Context, consumer recordConsumer, handler recordHandler, dlq deadLetterPublisher,
	observer commandObserver, options RunnerOptions, logger *slog.Logger, tracer trace.Tracer,
) (*Runner, error) {
	if options.Workers <= 0 || options.BatchTimeout <= 0 || options.FetchRetryDelay <= 0 {
		return nil, errors.New("consumer workers, batch timeout and retry delay must be positive")
	}
	if dlq == nil {
		return nil, errors.New("consumer requires a DLQ publisher")
	}
	stopCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
	runner := &Runner{
		consumer: consumer, handler: handler, options: options, logger: logger,
		stopCtx: stopCtx, stop: stop,
		dlq: dlq, observer: observer,
	}
	runner.processor = Tracing(recordHandlerFunc(runner.processRecord), tracer)
	return runner, nil
}

type recordHandlerFunc func(context.Context, *kgo.Record) error

func (f recordHandlerFunc) Handle(ctx context.Context, record *kgo.Record) error {
	return f(ctx, record)
}

func (r *Runner) Stop() {
	r.stop()
}

func (r *Runner) Run(ctx context.Context) error {
	pollCtx, cancelPoll := context.WithCancel(ctx)
	defer cancelPoll()
	stopCallback := context.AfterFunc(r.stopCtx, cancelPoll)
	defer stopCallback()
	for pollCtx.Err() == nil && r.stopCtx.Err() == nil {
		fetches := r.consumer.Poll(pollCtx)
		if fetches.IsClientClosed() {
			if pollCtx.Err() != nil || r.stopCtx.Err() != nil {
				return nil
			}
			return kgo.ErrClientClosed
		}
		fetchErrors := fetches.Errors()
		if pollCtx.Err() == nil && r.stopCtx.Err() == nil {
			for _, failure := range fetchErrors {
				r.logger.WarnContext(ctx, "fetch trip commands failed",
					"topic", failure.Topic, "partition", failure.Partition, "error", failure.Err)
			}
		}
		batchErr := r.processBatch(ctx, fetches)
		if batchErr != nil && pollCtx.Err() == nil && r.stopCtx.Err() == nil {
			r.logger.ErrorContext(ctx, "trip command batch failed; offsets rewound", "error", batchErr)
		}
		if batchErr != nil || len(fetchErrors) > 0 {
			timer := time.NewTimer(r.options.FetchRetryDelay)
			select {
			case <-pollCtx.Done():
				timer.Stop()
				return nil
			case <-timer.C:
			}
		}
	}
	return nil
}

type partitionResult struct {
	last *kgo.Record
	err  error
}

func (r *Runner) processBatch(ctx context.Context, fetches kgo.Fetches) (err error) {
	defer func() {
		if err != nil {
			r.consumer.Rewind(fetches)
		}
		r.consumer.AllowRebalance()
	}()
	ctx, cancel := context.WithTimeout(ctx, r.options.BatchTimeout)
	defer cancel()
	partitions := make([][]*kgo.Record, 0, fetches.NumRecords())
	indices := make(map[string]map[int32]int)
	fetches.EachPartition(func(partition kgo.FetchTopicPartition) {
		if len(partition.Records) == 0 {
			return
		}
		byPartition := indices[partition.Topic]
		if byPartition == nil {
			byPartition = make(map[int32]int)
			indices[partition.Topic] = byPartition
		}
		index, found := byPartition[partition.Partition]
		if !found {
			index = len(partitions)
			byPartition[partition.Partition] = index
			partitions = append(partitions, nil)
		}
		partitions[index] = append(partitions[index], partition.Records...)
	})
	if len(partitions) == 0 {
		return nil
	}
	jobs := make(chan []*kgo.Record, len(partitions))
	for _, records := range partitions {
		jobs <- records
	}
	close(jobs)
	results := make(chan partitionResult, len(partitions))
	var workers sync.WaitGroup
	for range min(r.options.Workers, len(partitions)) {
		workers.Go(func() {
			for records := range jobs {
				last, err := r.processPartition(ctx, records)
				results <- partitionResult{last: last, err: err}
			}
		})
	}
	workers.Wait()
	close(results)
	committed := make([]*kgo.Record, 0, len(partitions))
	var batchErr error
	for result := range results {
		if result.last != nil {
			committed = append(committed, result.last)
		}
		batchErr = errors.Join(batchErr, result.err)
	}
	if len(committed) > 0 {
		if err := r.consumer.Commit(ctx, committed...); err != nil {
			batchErr = errors.Join(batchErr, fmt.Errorf("commit trip commands: %w", err))
		}
	}
	return batchErr
}

func (r *Runner) processPartition(ctx context.Context, records []*kgo.Record) (*kgo.Record, error) {
	var last *kgo.Record
	for _, record := range records {
		if r.stopCtx.Err() != nil {
			break
		}
		if err := ctx.Err(); err != nil {
			return last, err
		}
		if err := r.processor.Handle(ctx, record); err != nil {
			return last, fmt.Errorf("process trip command %s[%d] offset %d: %w",
				record.Topic, record.Partition, record.Offset, err)
		}
		last = record
	}
	return last, nil
}

func (r *Runner) processRecord(ctx context.Context, record *kgo.Record) error {
	err := r.handler.Handle(ctx, record)
	if err == nil {
		return nil
	}
	span := trace.SpanFromContext(ctx)
	span.RecordError(err)
	span.SetStatus(codes.Error, "command processing failed")
	if ctx.Err() != nil {
		return ctx.Err()
	}
	reason := "handler_error"
	if errors.Is(err, ErrInvalidCommand) {
		reason = "invalid_command"
	}
	if publishErr := r.dlq.Publish(ctx, record, reason, err); publishErr != nil {
		return fmt.Errorf("send trip command to DLQ: %w", errors.Join(err, publishErr))
	}
	r.logger.ErrorContext(ctx, "trip command sent to DLQ", "topic", record.Topic,
		"partition", record.Partition, "offset", record.Offset, "reason", reason, "error", err)
	if r.observer != nil {
		r.observer.Consumed(ctx, "dlq")
	}
	return nil
}
