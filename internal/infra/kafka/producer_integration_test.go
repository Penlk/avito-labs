//go:build integration

package kafka_test

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/Penlk/avito-labs/internal/infra/kafka"
)

func TestProducerIntegration(t *testing.T) {
	brokers := os.Getenv("BROKER_BROKERS")
	if brokers == "" {
		t.Fatal("BROKER_BROKERS is required: load .env from tripgoctl")
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(brokers, ",")...),
		kgo.AllowIdempotentProduceCancellation())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	topic := "test-trip-events-" + uuid.NewString()
	request := kmsg.NewPtrCreateTopicsRequest()
	request.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: topic, NumPartitions: 1, ReplicationFactor: 1}}
	created, err := request.RequestWith(ctx, client)
	if err != nil {
		t.Fatal(err)
	}
	if len(created.Topics) != 1 || created.Topics[0].ErrorCode != 0 {
		t.Fatalf("create test topic: %v", created.Topics)
	}
	t.Cleanup(func() {
		cleanupCtx, stop := context.WithTimeout(context.WithoutCancel(t.Context()), 10*time.Second)
		defer stop()
		request := kmsg.NewPtrDeleteTopicsRequest()
		request.TopicNames = []string{topic}
		request.Topics = []kmsg.DeleteTopicsRequestTopic{{Topic: &topic}}
		deleted, err := request.RequestWith(cleanupCtx, client)
		if err != nil {
			t.Error(err)
			return
		}
		for _, result := range deleted.Topics {
			if result.ErrorCode != 0 && result.ErrorCode != kerr.UnknownTopicOrPartition.Code {
				t.Errorf("delete test topic: %v", kerr.ErrorForCode(result.ErrorCode))
			}
		}
	})
	consumer, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(brokers, ",")...),
		kgo.ConsumeTopics(topic), kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(consumer.Close)
	value := completedTrip(t)
	if err := kafka.NewProducer(client, topic, 5*time.Second).PublishTripCompleted(ctx, value); err != nil {
		t.Fatal(err)
	}
	for ctx.Err() == nil {
		fetched := consumer.PollRecords(ctx, 1)
		if errors := fetched.Errors(); len(errors) > 0 {
			t.Fatalf("consume test event: %v", errors)
		}
		for _, record := range fetched.Records() {
			var event struct {
				EventID   string `json:"event_id"`
				EventType string `json:"event_type"`
				TripID    string `json:"trip_id"`
			}
			if err := json.Unmarshal(record.Value, &event); err != nil {
				t.Fatal(err)
			}
			if record.Topic != topic || string(record.Key) != value.Id().String() ||
				event.TripID != value.Id().String() || event.EventType != expectedEventType || event.EventID == "" {
				t.Fatalf("unexpected Kafka event: topic=%s key=%s event=%+v", record.Topic, record.Key, event)
			}
			return
		}
	}
	t.Fatal(ctx.Err())
}
