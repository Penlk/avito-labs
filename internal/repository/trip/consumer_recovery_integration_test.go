//go:build integration

package trip_test

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/Penlk/avito-labs/internal/consumer/tripcommands"
	"github.com/Penlk/avito-labs/internal/infra/kafka"
	transaction "github.com/Penlk/avito-labs/internal/infra/postgres/transaction"
	"github.com/Penlk/avito-labs/internal/infra/telemetry"
	commandrepo "github.com/Penlk/avito-labs/internal/repository/processedcommand"
	repository "github.com/Penlk/avito-labs/internal/repository/trip"
	"github.com/Penlk/avito-labs/internal/usecase/trip/create"
)

type recoveringCommandConsumer struct {
	*kafka.Consumer
	commitFailed bool
	rewinds      int
	commits      int
	lastOffset   int64
	stop         func()
}

func (c *recoveringCommandConsumer) Commit(ctx context.Context, records ...*kgo.Record) error {
	if !c.commitFailed {
		c.commitFailed = true
		failedCtx, cancel := context.WithCancel(ctx)
		cancel()
		return c.Consumer.Commit(failedCtx, records...)
	}
	if err := c.Consumer.Commit(ctx, records...); err != nil {
		return err
	}
	c.commits++
	if records[0].Offset == c.lastOffset {
		c.stop()
	}
	return nil
}

func (c *recoveringCommandConsumer) Rewind(fetches kgo.Fetches) {
	c.rewinds++
	c.Consumer.Rewind(fetches)
}

func TestTripCommandRunnerRecoversCommitFailureIntegration(t *testing.T) {
	pool := database(t)
	client, brokers, topic, group := runnerBroker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	records := []*kgo.Record{runnerCommand(t, topic, 0), runnerCommand(t, topic, 0)}
	if err := client.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	consumer, err := kafka.NewConsumer(kafka.ConsumerOptions{
		Brokers: strings.Split(brokers, ","), Topic: topic, Group: group, MaxPollRecords: 1, CommitTimeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(consumer.Close)
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	events, err := telemetry.NewEvents(noop.NewMeterProvider().Meter("test"), logger)
	if err != nil {
		t.Fatal(err)
	}
	trips := repository.NewRepository(pool, 3*time.Second)
	commands := commandrepo.NewRepository(pool, 3*time.Second)
	tx := transaction.NewTxManager(pool, 3*time.Second)
	handler := tripcommands.New(create.NewCommand(create.New(trips, trips, tx, events), commands), nil)
	tracked := &recoveringCommandConsumer{Consumer: consumer, lastOffset: records[1].Offset}
	var handled []int64
	runner, err := tripcommands.NewRunner(ctx, tracked, runnerHandlerFunc(func(ctx context.Context, record *kgo.Record) error {
		handled = append(handled, record.Offset)
		return handler.Handle(ctx, record)
	}), kafka.NewDeadLetterPublisher(client, topic+".dlq", time.Second), nil,
		tripcommands.RunnerOptions{Workers: 1, BatchTimeout: 5 * time.Second, FetchRetryDelay: time.Millisecond},
		logger, tracenoop.NewTracerProvider().Tracer("test"))
	if err != nil {
		t.Fatal(err)
	}
	defer runner.Stop()
	tracked.stop = runner.Stop
	if err := runner.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if len(handled) != 3 || handled[0] != records[0].Offset || handled[1] != records[0].Offset ||
		handled[2] != records[1].Offset || tracked.rewinds != 1 || tracked.commits != 2 {
		t.Fatalf("consumer skipped unconfirmed records: handled=%v rewinds=%d commits=%d",
			handled, tracked.rewinds, tracked.commits)
	}
	assertRunnerRows(t, ctx, pool, 2)
	assertRunnerLag(t, ctx, kafka.NewLagReader(kadm.NewClient(client), topic, group, time.Second), 0)
}
