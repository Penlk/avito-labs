package kafka_test

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Penlk/avito-labs/internal/infra/kafka"
)

func consumerOptions() kafka.ConsumerOptions {
	return kafka.ConsumerOptions{
		Brokers: []string{"127.0.0.1:1"}, Topic: "trip.commands.test", Group: "test-trip-service",
		MaxPollRecords: 1, CommitTimeout: time.Second,
	}
}

func TestConsumerOptions(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*kafka.ConsumerOptions)
	}{
		{"missing brokers", func(o *kafka.ConsumerOptions) { o.Brokers = nil }},
		{"missing topic", func(o *kafka.ConsumerOptions) { o.Topic = "" }},
		{"missing group", func(o *kafka.ConsumerOptions) { o.Group = "" }},
		{"zero poll limit", func(o *kafka.ConsumerOptions) { o.MaxPollRecords = 0 }},
		{"negative poll limit", func(o *kafka.ConsumerOptions) { o.MaxPollRecords = -1 }},
		{"zero commit timeout", func(o *kafka.ConsumerOptions) { o.CommitTimeout = 0 }},
		{"negative commit timeout", func(o *kafka.ConsumerOptions) { o.CommitTimeout = -time.Second }},
		{"negative rebalance timeout", func(o *kafka.ConsumerOptions) { o.RebalanceTimeout = -time.Second }},
	} {
		t.Run(test.name, func(t *testing.T) {
			options := consumerOptions()
			test.change(&options)
			consumer, err := kafka.NewConsumer(options)
			if consumer != nil {
				consumer.Close()
			}
			if err == nil {
				t.Fatal("invalid consumer configuration was accepted")
			}
		})
	}
}

func TestConsumerCanceledPoll(t *testing.T) {
	consumer, err := kafka.NewConsumer(consumerOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(consumer.Close)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	fetches := consumer.Poll(ctx)
	if fetches.NumRecords() != 0 || !errors.Is(fetches.Err(), context.Canceled) {
		t.Fatalf("canceled poll returned records=%d err=%v", fetches.NumRecords(), fetches.Err())
	}
}

func TestConsumerCommitCancellation(t *testing.T) {
	for _, canceled := range []bool{false, true} {
		name := "timeout"
		if canceled {
			name = "canceled"
		}
		t.Run(name, func(t *testing.T) {
			options := consumerOptions()
			options.Brokers = []string{unresponsiveBroker(t)}
			options.CommitTimeout = 50 * time.Millisecond
			consumer, err := kafka.NewConsumer(options)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(consumer.Close)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			want := context.DeadlineExceeded
			if canceled {
				cancel()
				want = context.Canceled
			}
			err = consumer.Commit(ctx, &kgo.Record{Topic: options.Topic, Partition: 0, Offset: 42})
			if !errors.Is(err, want) {
				t.Fatalf("commit error=%v want=%v", err, want)
			}
			if !canceled && ctx.Err() != nil {
				t.Fatal("commit waited for the caller's deadline instead of its own timeout")
			}
		})
	}
}

func unresponsiveBroker(t *testing.T) string {
	t.Helper()
	listener, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer func() {
			if err := conn.Close(); err != nil {
				t.Error(err)
			}
		}()
		<-stop
	}()
	t.Cleanup(func() {
		close(stop)
		if err := listener.Close(); err != nil {
			t.Error(err)
		}
		<-done
	})
	return listener.Addr().String()
}

func TestConsumerCloseUnblocksPoll(t *testing.T) {
	consumer, err := kafka.NewConsumer(consumerOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(consumer.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	started, finished := make(chan struct{}), make(chan kgo.Fetches, 1)
	go func() {
		close(started)
		finished <- consumer.Poll(ctx)
	}()
	<-started
	consumer.Close()
	consumer.Close()
	select {
	case fetches := <-finished:
		if !errors.Is(fetches.Err(), kgo.ErrClientClosed) {
			t.Fatalf("closed consumer returned %v", fetches.Err())
		}
	case <-ctx.Done():
		t.Fatal("closing consumer did not unblock polling")
	}
}
