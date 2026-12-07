//go:build integration

package trip_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Masterminds/squirrel"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/Penlk/avito-labs/internal/consumer/tripcommands"
	"github.com/Penlk/avito-labs/internal/infra/kafka"
	transaction "github.com/Penlk/avito-labs/internal/infra/postgres/transaction"
	"github.com/Penlk/avito-labs/internal/infra/telemetry"
	commandrepo "github.com/Penlk/avito-labs/internal/repository/processedcommand"
	repository "github.com/Penlk/avito-labs/internal/repository/trip"
	"github.com/Penlk/avito-labs/internal/usecase/trip/create"
)

type runnerHandlerFunc func(context.Context, *kgo.Record) error

func (f runnerHandlerFunc) Handle(ctx context.Context, record *kgo.Record) error {
	return f(ctx, record)
}

type trackingCommandConsumer struct {
	*kafka.Consumer
	commits chan []*kgo.Record
}

type trackingDeadLetters struct {
	publisher *kafka.DeadLetterPublisher
	seen      chan struct{}
}

func (p trackingDeadLetters) Publish(ctx context.Context, record *kgo.Record, reason string, cause error) error {
	if err := p.publisher.Publish(ctx, record, reason, cause); err != nil {
		return err
	}
	p.seen <- struct{}{}
	return nil
}

func (c *trackingCommandConsumer) Commit(ctx context.Context, records ...*kgo.Record) error {
	if err := c.Consumer.Commit(ctx, records...); err != nil {
		return err
	}
	c.commits <- append([]*kgo.Record(nil), records...)
	return nil
}

func runnerBroker(t *testing.T) (*kgo.Client, string, string, string) {
	t.Helper()
	brokers := os.Getenv("BROKER_BROKERS")
	if brokers == "" {
		t.Fatal("BROKER_BROKERS is required: run make test-integration")
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(brokers, ",")...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	topic, group := "test-command-runner-"+uuid.NewString(), "test-command-runner-"+uuid.NewString()
	dlqTopic := topic + ".dlq"
	request := kmsg.NewPtrCreateTopicsRequest()
	request.Topics = []kmsg.CreateTopicsRequestTopic{
		{Topic: topic, NumPartitions: 2, ReplicationFactor: 1},
		{Topic: dlqTopic, NumPartitions: 1, ReplicationFactor: 1},
	}
	created, err := request.RequestWith(ctx, client)
	if err != nil {
		t.Fatal(err)
	}
	for _, result := range created.Topics {
		if result.ErrorCode != 0 {
			t.Fatalf("create consumer test topic: %v", created.Topics)
		}
	}
	t.Cleanup(func() {
		cleanupCtx, stop := context.WithTimeout(context.WithoutCancel(t.Context()), 10*time.Second)
		defer stop()
		groups := kmsg.NewPtrDeleteGroupsRequest()
		groups.Groups = []string{group}
		deletedGroups, err := groups.RequestWith(cleanupCtx, client)
		if err != nil {
			t.Error(err)
		} else {
			for _, result := range deletedGroups.Groups {
				if result.ErrorCode != 0 && result.ErrorCode != kerr.GroupIDNotFound.Code {
					t.Error(kerr.ErrorForCode(result.ErrorCode))
				}
			}
		}
		topics := kmsg.NewPtrDeleteTopicsRequest()
		topics.TopicNames = []string{topic, dlqTopic}
		topics.Topics = []kmsg.DeleteTopicsRequestTopic{{Topic: &topic}, {Topic: &dlqTopic}}
		deletedTopics, err := topics.RequestWith(cleanupCtx, client)
		if err != nil {
			t.Error(err)
			return
		}
		for _, result := range deletedTopics.Topics {
			if result.ErrorCode != 0 && result.ErrorCode != kerr.UnknownTopicOrPartition.Code {
				t.Error(kerr.ErrorForCode(result.ErrorCode))
			}
		}
	})
	return client, brokers, topic, group
}

type runnerCoordinates struct {
	Latitude  float64 `json:"latitude"`
	Longitude float64 `json:"longitude"`
}

func runnerCommand(t *testing.T, topic string, partition int32) *kgo.Record {
	t.Helper()
	driver := uuid.New()
	body, err := json.Marshal(map[string]any{
		"command_id": uuid.New(), "driver_id": driver, "user_id": uuid.New(), "price": 1000,
		"start_point": runnerCoordinates{Latitude: 55, Longitude: 37},
		"end_point":   runnerCoordinates{Latitude: 56, Longitude: 38}, "issued_at": time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return &kgo.Record{Topic: topic, Partition: partition, Key: []byte(driver.String()), Value: body}
}

func TestTripCommandRunnerIntegration(t *testing.T) {
	pool := database(t)
	client, brokers, topic, group := runnerBroker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	first, second := runnerCommand(t, topic, 0), runnerCommand(t, topic, 1)
	duplicate := &kgo.Record{Topic: topic, Partition: 0, Key: first.Key, Value: first.Value}
	broken := &kgo.Record{Topic: topic, Partition: 0, Key: first.Key, Value: []byte("{broken")}
	following := runnerCommand(t, topic, 0)
	conflict := conflictingRunnerCommand(t, second)
	records := []*kgo.Record{first, duplicate, broken, following, second, conflict}
	if err := client.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	consumer, err := kafka.NewConsumer(kafka.ConsumerOptions{
		Brokers: strings.Split(brokers, ","), Topic: topic, Group: group, MaxPollRecords: 100, CommitTimeout: 5 * time.Second,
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
	lag := kafka.NewLagReader(kadm.NewClient(client), topic, group, 5*time.Second)
	assertRunnerLag(t, ctx, lag, int64(len(records)))
	kafkaMetrics, metricsReader := runnerMetrics(t, lag)
	handler := tripcommands.New(create.NewCommand(create.New(trips, trips, tx, events), commands), kafkaMetrics)
	seen := make(chan struct{}, len(records))
	tracked := &trackingCommandConsumer{Consumer: consumer, commits: make(chan []*kgo.Record, len(records))}
	dlq := trackingDeadLetters{
		publisher: kafka.NewDeadLetterPublisher(kafka.NewObservedProducer(client, kafkaMetrics,
			tracenoop.NewTracerProvider().Tracer("test")), topic+".dlq", 5*time.Second),
		seen: seen,
	}
	runner, err := tripcommands.NewRunner(ctx, tracked, runnerHandlerFunc(func(ctx context.Context, record *kgo.Record) error {
		if err := handler.Handle(ctx, record); err != nil {
			return err
		}
		seen <- struct{}{}
		return nil
	}), dlq, kafkaMetrics, tripcommands.RunnerOptions{Workers: 2, BatchTimeout: 10 * time.Second, FetchRetryDelay: time.Millisecond}, logger, tracenoop.NewTracerProvider().Tracer("test"))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	var runErr error
	go func() {
		defer close(done)
		runErr = runner.Run(ctx)
	}()
	t.Cleanup(func() {
		runner.Stop()
		cancel()
		<-done
	})
	for range records {
		select {
		case <-seen:
		case <-done:
			t.Fatalf("consumer stopped before processing all commands: %v", runErr)
		case <-ctx.Done():
			t.Fatal("commands did not reach PostgreSQL")
		}
	}
	runner.Stop()
	select {
	case <-done:
		if runErr != nil {
			t.Fatal(runErr)
		}
	case <-ctx.Done():
		t.Fatal("consumer did not commit and stop")
	}
	assertRunnerRows(t, ctx, pool, 3)
	committed := make(map[int32]int64)
	for len(tracked.commits) > 0 {
		for _, record := range <-tracked.commits {
			committed[record.Partition] = record.Offset
		}
	}
	if len(committed) != 2 || committed[0] != following.Offset || committed[1] != conflict.Offset {
		t.Fatalf("incorrect committed partition progress: %v", committed)
	}
	assertRunnerLag(t, ctx, lag, 0)
	assertRunnerKafkaMetrics(t, ctx, metricsReader)
	assertRunnerDLQ(t, ctx, brokers, topic+".dlq", []*kgo.Record{broken, conflict})
}

func conflictingRunnerCommand(t *testing.T, original *kgo.Record) *kgo.Record {
	t.Helper()
	var body map[string]any
	if err := json.Unmarshal(original.Value, &body); err != nil {
		t.Fatal(err)
	}
	body["command_id"] = uuid.NewString()
	value, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	return &kgo.Record{Topic: original.Topic, Partition: original.Partition, Key: original.Key, Value: value}
}

func runnerMetrics(t *testing.T, lag *kafka.LagReader) (*telemetry.KafkaMetrics, *sdkmetric.ManualReader) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		if err := provider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Error(err)
		}
	})
	meter := provider.Meter("test-kafka")
	metrics, err := telemetry.NewKafkaMetrics(meter)
	if err != nil {
		t.Fatal(err)
	}
	if err := telemetry.RegisterConsumerLag(meter, lag); err != nil {
		t.Fatal(err)
	}
	return metrics, reader
}

func assertRunnerLag(t *testing.T, ctx context.Context, lag *kafka.LagReader, want int64) {
	t.Helper()
	if value, err := lag.Lag(ctx); err != nil || value != want {
		t.Fatalf("group lag=%d want=%d err=%v", value, want, err)
	}
}

func assertRunnerRows(t *testing.T, ctx context.Context, pool *pgxpool.Pool, want int64) {
	t.Helper()
	for _, table := range []string{"trips", "trip_status_history", "processed_commands"} {
		query, args, err := squirrel.Select("count(*)").From(table).ToSql()
		if err != nil {
			t.Fatal(err)
		}
		var count int64
		if err := pool.QueryRow(ctx, query, args...).Scan(&count); err != nil || count != want {
			t.Fatalf("%s rows=%d want=%d err=%v", table, count, want, err)
		}
	}
}

func assertRunnerKafkaMetrics(t *testing.T, ctx context.Context, reader *sdkmetric.ManualReader) {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &data); err != nil {
		t.Fatal(err)
	}
	want := map[string]int64{"ok": 3, "duplicate": 1, "dlq": 2}
	lagSeen, publishSeen := false, false
	for _, scope := range data.ScopeMetrics {
		for _, value := range scope.Metrics {
			switch value.Name {
			case "tripgo.commands.consumed":
				for _, point := range value.Data.(metricdata.Sum[int64]).DataPoints {
					result, _ := point.Attributes.Value("result")
					if point.Value != want[result.AsString()] {
						t.Fatalf("incorrect consumption result %s=%d", result.AsString(), point.Value)
					}
					delete(want, result.AsString())
				}
			case "tripgo.consumer.lag":
				points := value.Data.(metricdata.Gauge[int64]).DataPoints
				lagSeen = len(points) == 1 && points[0].Value == 0
			case "messaging.publish.duration":
				points := value.Data.(metricdata.Histogram[float64]).DataPoints
				publishSeen = len(points) == 1 && points[0].Count == 2
			}
		}
	}
	if len(want) != 0 || !lagSeen || !publishSeen {
		t.Fatalf("missing Kafka metrics: counters=%v lag=%t publish=%t", want, lagSeen, publishSeen)
	}
}

func assertRunnerDLQ(t *testing.T, ctx context.Context, brokers, topic string, originals []*kgo.Record) {
	t.Helper()
	consumer, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(brokers, ",")...), kgo.ConsumeTopics(topic))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(consumer.Close)
	remaining := make(map[string]*kgo.Record)
	for _, original := range originals {
		key := strconv.FormatInt(int64(original.Partition), 10) + ":" + strconv.FormatInt(original.Offset, 10)
		remaining[key] = original
	}
	for len(remaining) > 0 && ctx.Err() == nil {
		fetches := consumer.PollRecords(ctx, len(remaining))
		if errs := fetches.Errors(); len(errs) != 0 {
			t.Fatal(errs)
		}
		for _, record := range fetches.Records() {
			headers := make(map[string]string)
			for _, header := range record.Headers {
				headers[header.Key] = string(header.Value)
			}
			key := headers["dlq.original_partition"] + ":" + headers["dlq.original_offset"]
			original := remaining[key]
			if original == nil || !bytes.Equal(record.Value, original.Value) || !bytes.Equal(record.Key, original.Key) ||
				headers["dlq.original_topic"] != original.Topic || headers["dlq.reason"] == "" || headers["dlq.error"] == "" ||
				headers["dlq.occurred_at"] == "" {
				t.Fatalf("invalid DLQ record: headers=%v", headers)
			}
			delete(remaining, key)
		}
	}
	if len(remaining) != 0 {
		t.Fatal("DLQ records were not delivered")
	}
}
