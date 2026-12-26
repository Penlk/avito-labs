package kafka_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/mock/gomock"

	"github.com/Penlk/avito-labs/internal/infra/kafka"
	"github.com/Penlk/avito-labs/internal/infra/retry"
)

func retryPolicy(t *testing.T) *retry.Policy {
	t.Helper()
	p, err := retry.New(retry.Config{MaxAttempts: 3, Initial: 100 * time.Millisecond, Max: time.Second, Multiplier: 2})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestRetryingProducerErrors(t *testing.T) {
	for _, tt := range []struct {
		name  string
		err   error
		calls int
	}{
		{"broker unavailable", kerr.BrokerNotAvailable, 3},
		{"timeout", context.DeadlineExceeded, 3},
		{"driver retries exhausted", kgo.ErrRecordRetries, 3},
		{"driver timeout", kgo.ErrRecordTimeout, 3},
		{"authorization", kerr.TopicAuthorizationFailed, 1},
		{"invalid record", kerr.InvalidRecord, 1},
		{"canceled", context.Canceled, 1},
		{"unknown", errors.New("unknown failure"), 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client := NewMockrecordProducer(gomock.NewController(t))
				client.EXPECT().ProduceSync(gomock.Any(), gomock.Any()).DoAndReturn(
					func(_ context.Context, records ...*kgo.Record) kgo.ProduceResults {
						return kgo.ProduceResults{{Record: records[0], Err: tt.err}}
					}).Times(tt.calls)
				producer := kafka.NewProducer(kafka.NewRetryingProducer(client, retryPolicy(t)), testTopic, time.Second)
				if err := producer.PublishTripCompleted(t.Context(), completedTrip(t)); !errors.Is(err, tt.err) {
					t.Fatalf("cause lost: %v", err)
				}
			})
		})
	}
}

func TestRetryingProducerKeepsEvent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := NewMockrecordProducer(gomock.NewController(t))
		var first *kgo.Record
		calls := 0
		client.EXPECT().ProduceSync(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, records ...*kgo.Record) kgo.ProduceResults {
				calls++
				record := records[0]
				if calls == 1 {
					first = record
					return kgo.ProduceResults{{Record: record, Err: kerr.NotLeaderForPartition}}
				}
				if record != first {
					t.Error("event recreated on retry")
				}
				return kgo.ProduceResults{{Record: record}}
			}).Times(2)
		producer := kafka.NewProducer(kafka.NewRetryingProducer(client, retryPolicy(t)), testTopic, time.Second)
		if err := producer.PublishTripCompleted(t.Context(), completedTrip(t)); err != nil {
			t.Fatal(err)
		}
	})
}

func TestRetryingDLQBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := NewMockrecordProducer(gomock.NewController(t))
		client.EXPECT().ProduceSync(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, records ...*kgo.Record) kgo.ProduceResults {
				return kgo.ProduceResults{{Record: records[0], Err: kerr.RequestTimedOut}}
			})
		producer := kafka.NewDeadLetterPublisher(kafka.NewRetryingProducer(client, retryPolicy(t)), "dlq", 50*time.Millisecond)
		start := time.Now()
		err := producer.Publish(t.Context(), &kgo.Record{Topic: testTopic}, "invalid", errors.New("bad command"))
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 50*time.Millisecond {
			t.Fatalf("DLQ budget exceeded: elapsed=%v err=%v", time.Since(start), err)
		}
	})
}

func TestRetryingBatchDoesNotResendSuccesses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := NewMockrecordProducer(gomock.NewController(t))
		first := &kgo.Record{Topic: testTopic, Value: []byte("first")}
		second := &kgo.Record{Topic: testTopic, Value: []byte("second")}
		gomock.InOrder(
			client.EXPECT().ProduceSync(gomock.Any(), first).Return(kgo.ProduceResults{{Record: first}}),
			client.EXPECT().ProduceSync(gomock.Any(), second).Return(kgo.ProduceResults{{Record: second, Err: kerr.NotLeaderForPartition}}),
			client.EXPECT().ProduceSync(gomock.Any(), second).Return(kgo.ProduceResults{{Record: second}}),
		)
		results := kafka.NewRetryingProducer(client, retryPolicy(t)).ProduceSync(t.Context(), first, second)
		if len(results) != 2 || results.FirstErr() != nil {
			t.Fatalf("unexpected batch result: %v", results)
		}
	})
}
