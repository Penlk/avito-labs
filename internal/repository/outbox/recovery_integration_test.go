//go:build integration

package outbox_test

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	domain "github.com/Penlk/avito-labs/internal/domain/outbox"
	"github.com/Penlk/avito-labs/internal/infra/kafka"
	transaction "github.com/Penlk/avito-labs/internal/infra/postgres/transaction"
	repository "github.com/Penlk/avito-labs/internal/repository/outbox"
	triprepo "github.com/Penlk/avito-labs/internal/repository/trip"
	"github.com/Penlk/avito-labs/internal/usecase/trip/finish"
)

func TestOutboxBrokerRecovery(t *testing.T) {
	brokers := os.Getenv("BROKER_BROKERS")
	if brokers == "" {
		t.Fatal("BROKER_BROKERS is required")
	}
	pool := database(t)
	trips := triprepo.NewRepository(pool, queryTimeout)
	value := createActive(t, pool)
	repo := repository.NewRepository(pool, queryTimeout)
	// Finishing the trip needs only PostgreSQL, even with no working broker.
	usecase := finish.New(trips, trips, trips, transaction.NewTxManager(pool, queryTimeout), noopEvents{}, noopEvents{}, repo)
	if _, err := usecase.Finish(t.Context(), value.Id()); err != nil {
		t.Fatal(err)
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(brokers, ",")...), kgo.AllowIdempotentProduceCancellation())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	topic := "test-outbox-" + uuid.NewString()
	admin := kadm.NewClient(client)
	if _, err := admin.CreateTopic(ctx, 1, 1, nil, topic); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, stop := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer stop()
		if _, err := admin.DeleteTopic(ctx, topic); err != nil {
			t.Error(err)
		}
	})
	unavailable, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:1"), kgo.AllowIdempotentProduceCancellation(), kgo.RecordRetries(0))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(unavailable.Close)
	target := kafka.NewProducer(unavailable, topic, 100*time.Millisecond)
	var ids []uuid.UUID
	publisher := newWorker(t, pool, func(ctx context.Context, event domain.Event) error {
		ids = append(ids, event.ID)
		return target.PublishEvent(ctx, event)
	}, 10)
	if err := publisher.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	var attempts int
	var pending bool
	if err := pool.QueryRow(ctx, `SELECT attempts,published_at IS NULL FROM outbox_events WHERE aggregate_id=$1`, value.Id()).Scan(&attempts, &pending); err != nil || attempts != 1 || !pending {
		t.Fatalf("outage lost event: attempts=%d pending=%t err=%v", attempts, pending, err)
	}
	target = kafka.NewProducer(client, topic, 5*time.Second)
	// Make the scheduled retry due without sleeping in the test.
	if _, err := pool.Exec(ctx, `UPDATE outbox_events SET next_attempt_at=clock_timestamp()`); err != nil {
		t.Fatal(err)
	}
	if err := publisher.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if len(ids) != 2 || ids[0] != ids[1] {
		t.Fatalf("event ID changed across recovery: %v", ids)
	}
	if err := pool.QueryRow(ctx, `SELECT published_at IS NULL FROM outbox_events WHERE id=$1`, ids[0]).Scan(&pending); err != nil || pending {
		t.Fatalf("event not marked published: pending=%t err=%v", pending, err)
	}
	consumer, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(brokers, ",")...), kgo.ConsumeTopics(topic), kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(consumer.Close)
	records := consumer.PollRecords(ctx, 1)
	if err := records.Err(); err != nil {
		t.Fatal(err)
	}
	if records.NumRecords() != 1 {
		t.Fatal("event missing from Kafka")
	}
	record := records.Records()[0]
	var payload map[string]any
	if err := json.Unmarshal(record.Value, &payload); err != nil {
		t.Fatal(err)
	}
	if string(record.Key) != value.Id().String() || payload["event_id"] != ids[0].String() || payload["trip_id"] != value.Id().String() {
		t.Fatalf("incorrect recovered event: %s", record.Value)
	}
}
