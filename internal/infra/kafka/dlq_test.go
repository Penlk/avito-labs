package kafka_test

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/mock/gomock"

	"github.com/Penlk/avito-labs/internal/infra/kafka"
)

const (
	testCommandsTopic = "commands"
	contentTypeHeader = "content-type"
	jsonContentType   = "application/json"
)

func TestDeadLetterPreservesOriginalRecord(t *testing.T) {
	client := NewMockrecordProducer(gomock.NewController(t))
	original := &kgo.Record{
		Topic: testCommandsTopic, Partition: 2, Offset: 42, Key: []byte("driver"), Value: []byte("{broken"),
		Headers:   []kgo.RecordHeader{{Key: contentTypeHeader, Value: []byte(jsonContentType)}},
		Timestamp: time.Now().UTC(),
	}
	snapshot := *original
	cause := errors.New("invalid JSON")
	client.EXPECT().ProduceSync(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, records ...*kgo.Record) kgo.ProduceResults {
			deadline, ok := ctx.Deadline()
			if !ok || deadline.After(time.Now().Add(time.Second)) {
				t.Error("DLQ publication has no timeout")
			}
			record := records[0]
			if record.Topic != "commands.dlq" || string(record.Key) != string(original.Key) ||
				string(record.Value) != string(original.Value) || len(record.Headers) != 7 || !record.Timestamp.Equal(original.Timestamp) {
				t.Fatalf("original record was changed: %+v", record)
			}
			headers := make(map[string]string)
			for _, header := range record.Headers {
				headers[header.Key] = string(header.Value)
			}
			for key, value := range map[string]string{
				contentTypeHeader: jsonContentType, "dlq.reason": "invalid_command", "dlq.error": cause.Error(),
				"dlq.original_topic": testCommandsTopic, "dlq.original_partition": "2", "dlq.original_offset": "42",
			} {
				if headers[key] != value {
					t.Fatalf("header %s=%q want=%q", key, headers[key], value)
				}
			}
			occurred, err := time.Parse(time.RFC3339Nano, headers["dlq.occurred_at"])
			if err != nil || occurred.IsZero() || headers["dlq.occurred_at"][len(headers["dlq.occurred_at"])-1] != 'Z' {
				t.Fatal("DLQ occurrence time is not UTC RFC3339")
			}
			return kgo.ProduceResults{{Record: record}}
		})
	if err := kafka.NewDeadLetterPublisher(client, "commands.dlq", time.Second).
		Publish(t.Context(), original, "invalid_command", cause); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(*original, snapshot) {
		t.Fatal("DLQ publication mutated the consumed record")
	}
}

func TestDeadLetterPreservesPublishError(t *testing.T) {
	client := NewMockrecordProducer(gomock.NewController(t))
	failure := errors.New("broker unavailable")
	client.EXPECT().ProduceSync(gomock.Any(), gomock.Any()).Return(kgo.ProduceResults{{Err: failure}})
	err := kafka.NewDeadLetterPublisher(client, "commands.dlq", time.Second).
		Publish(t.Context(), &kgo.Record{}, "handler_error", errors.New("database failed"))
	if !errors.Is(err, failure) {
		t.Fatalf("DLQ publish error was lost: %v", err)
	}
}

func TestObservedProducerMeasuresFailedPublication(t *testing.T) {
	ctrl := gomock.NewController(t)
	client, observer := NewMockrecordProducer(ctrl), NewMockpublishObserver(ctrl)
	failure := errors.New("broker unavailable")
	record := &kgo.Record{Topic: "events"}
	client.EXPECT().ProduceSync(gomock.Any(), record).Return(kgo.ProduceResults{{Record: record, Err: failure}})
	observer.EXPECT().Published(gomock.Any(), "events", gomock.Any()).Do(
		func(_ context.Context, _ string, elapsed time.Duration) {
			if elapsed < 0 {
				t.Error("negative publish duration")
			}
		})
	producer := kafka.NewObservedProducer(client, observer, noop.NewTracerProvider().Tracer("test"))
	if err := producer.ProduceSync(t.Context(), record).FirstErr(); !errors.Is(err, failure) {
		t.Fatalf("observed producer changed the result: %v", err)
	}
}
