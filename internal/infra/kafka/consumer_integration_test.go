//go:build integration

package kafka_test

import (
	"bytes"
	"context"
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

func TestConsumerManualCommitIntegration(t *testing.T) {
	brokers := os.Getenv("BROKER_BROKERS")
	if brokers == "" {
		t.Fatal("BROKER_BROKERS is required: load .env from tripgoctl")
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(brokers, ",")...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	topic := consumerTestTopic(t, client)
	group := "test-trip-service-" + uuid.NewString()
	t.Cleanup(func() {
		cleanupCtx, stop := context.WithTimeout(context.WithoutCancel(t.Context()), 10*time.Second)
		defer stop()
		request := kmsg.NewPtrDeleteGroupsRequest()
		request.Groups = []string{group}
		deleted, err := request.RequestWith(cleanupCtx, client)
		if err != nil {
			t.Error(err)
			return
		}
		for _, result := range deleted.Groups {
			if result.ErrorCode != 0 && result.ErrorCode != kerr.GroupIDNotFound.Code {
				t.Errorf("delete test group: %v", kerr.ErrorForCode(result.ErrorCode))
			}
		}
	})
	records := []*kgo.Record{
		{
			Topic: topic, Key: []byte("driver-1"), Value: []byte(`{"command_id":"first"}`),
			Headers: []kgo.RecordHeader{{Key: contentTypeHeader, Value: []byte("application/json")}},
		},
		{Topic: topic, Key: []byte("driver-1"), Value: []byte(`{"command_id":"second"}`)},
	}
	if err := client.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	newConsumer := func() *kafka.Consumer {
		t.Helper()
		consumer, err := kafka.NewConsumer(kafka.ConsumerOptions{
			Brokers: strings.Split(brokers, ","), Topic: topic, Group: group,
			MaxPollRecords: 1, CommitTimeout: 5 * time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(consumer.Close)
		return consumer
	}
	poll := func(consumer *kafka.Consumer, want *kgo.Record) *kgo.Record {
		t.Helper()
		for ctx.Err() == nil {
			fetches := consumer.Poll(ctx)
			if errors := fetches.Errors(); len(errors) > 0 {
				t.Fatalf("poll test commands: %v", errors)
			}
			got := fetches.Records()
			if len(got) == 0 {
				consumer.AllowRebalance()
				continue
			}
			if len(got) != 1 || got[0].Topic != topic || got[0].Partition != want.Partition ||
				got[0].Offset != want.Offset || !bytes.Equal(got[0].Key, want.Key) || !bytes.Equal(got[0].Value, want.Value) {
				t.Fatalf("unexpected commands after restart: got=%v want offset=%d", got, want.Offset)
			}
			if len(got[0].Headers) != len(want.Headers) {
				t.Fatal("record headers were lost")
			}
			for i, header := range got[0].Headers {
				if header.Key != want.Headers[i].Key || !bytes.Equal(header.Value, want.Headers[i].Value) {
					t.Fatal("record headers were changed")
				}
			}
			return got[0]
		}
		t.Fatal(ctx.Err())
		return nil
	}

	// Polling the next batch and closing must not acknowledge either record.
	first := newConsumer()
	initial := poll(first, records[0])
	first.AllowRebalance()
	poll(first, records[1])
	first.Rewind(consumerBatch(initial, records[1]))
	first.AllowRebalance()
	poll(first, records[0]) // Without a first commit, the same client must replay the batch's first record.
	first.Close()           // Also checks closing with an outstanding rebalance block.

	second := newConsumer()
	replayed := poll(second, records[0])
	if err := second.Commit(ctx, replayed); err != nil {
		t.Fatal(err)
	}
	second.AllowRebalance()
	poll(second, records[1])
	second.Rewind(consumerBatch(replayed, records[1]))
	second.AllowRebalance()
	poll(second, records[1]) // Rewind must retain the successful prefix commit, even if the batch starts earlier.
	second.Close()

	// A new member of the same group must resume immediately after the committed record.
	third := newConsumer()
	remaining := poll(third, records[1])
	if err := third.Commit(ctx, remaining); err != nil {
		t.Fatal(err)
	}
	third.AllowRebalance()
}

func consumerBatch(records ...*kgo.Record) kgo.Fetches {
	return kgo.Fetches{{Topics: []kgo.FetchTopic{{
		Topic:      records[0].Topic,
		Partitions: []kgo.FetchPartition{{Partition: records[0].Partition, Records: records}},
	}}}}
}

func consumerTestTopic(t *testing.T, client *kgo.Client) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	topic := "test-trip-commands-" + uuid.NewString()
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
	return topic
}
