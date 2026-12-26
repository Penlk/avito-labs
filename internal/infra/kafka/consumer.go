package kafka

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type ConsumerOptions struct {
	Brokers          []string
	Topic            string
	Group            string
	MaxPollRecords   int
	CommitTimeout    time.Duration
	RebalanceTimeout time.Duration
}

type Consumer struct {
	client         *kgo.Client
	maxPollRecords int
	commitTimeout  time.Duration
	closeOnce      sync.Once
	closeErr       error
}

func NewConsumer(options ConsumerOptions) (*Consumer, error) {
	if len(options.Brokers) == 0 || options.Topic == "" || options.Group == "" {
		return nil, errors.New("consumer requires Kafka brokers, topic and group")
	}
	if options.MaxPollRecords <= 0 || options.CommitTimeout <= 0 || options.RebalanceTimeout < 0 {
		return nil, errors.New("consumer poll limit and commit timeout must be positive")
	}
	if options.RebalanceTimeout == 0 {
		options.RebalanceTimeout = time.Minute
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(options.Brokers...),
		kgo.ConsumeTopics(options.Topic),
		kgo.ConsumerGroup(options.Group),
		kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.RebalanceTimeout(options.RebalanceTimeout),
	)
	if err != nil {
		return nil, fmt.Errorf("create Kafka consumer: %w", err)
	}
	return &Consumer{client: client, maxPollRecords: options.MaxPollRecords, commitTimeout: options.CommitTimeout}, nil
}

func (c *Consumer) Poll(ctx context.Context) kgo.Fetches {
	return c.client.PollRecords(ctx, c.maxPollRecords)
}

func (c *Consumer) Commit(ctx context.Context, records ...*kgo.Record) error {
	ctx, cancel := context.WithTimeout(ctx, c.commitTimeout)
	defer cancel()
	if err := c.client.CommitRecords(ctx, records...); err != nil {
		return fmt.Errorf("commit Kafka offsets: %w", err)
	}
	return nil
}

func (c *Consumer) AllowRebalance() {
	c.client.AllowRebalance()
}

// Rewind must run after processing finishes and before AllowRebalance, on the polling goroutine.
func (c *Consumer) Rewind(fetches kgo.Fetches) {
	committed := c.client.CommittedOffsets()
	offsets := make(map[string]map[int32]kgo.EpochOffset)
	fetches.EachRecord(func(record *kgo.Record) {
		partitions := offsets[record.Topic]
		if partitions == nil {
			partitions = make(map[int32]kgo.EpochOffset)
			offsets[record.Topic] = partitions
		}
		offset := kgo.EpochOffset{Epoch: record.LeaderEpoch, Offset: record.Offset}
		if previous, found := partitions[record.Partition]; found && previous.Offset < offset.Offset {
			offset = previous
		}
		if confirmed, found := committed[record.Topic][record.Partition]; found && confirmed.Offset >= 0 {
			offset = confirmed
		}
		partitions[record.Partition] = offset
	})
	c.client.SetOffsets(offsets)
}

func (c *Consumer) Close() {
	c.closeOnce.Do(c.client.CloseAllowingRebalance)
}

func (c *Consumer) CloseContext(ctx context.Context) error {
	c.closeOnce.Do(func() {
		c.client.AllowRebalance()
		c.closeErr = c.client.LeaveGroupContext(ctx)
		c.client.CloseAllowingRebalance()
	})
	return c.closeErr
}
