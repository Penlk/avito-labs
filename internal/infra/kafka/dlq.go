package kafka

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type DeadLetterPublisher struct {
	client  recordProducer
	topic   string
	timeout time.Duration
}

func NewDeadLetterPublisher(client recordProducer, topic string, timeout time.Duration) *DeadLetterPublisher {
	return &DeadLetterPublisher{client: client, topic: topic, timeout: timeout}
}

func (p *DeadLetterPublisher) Publish(ctx context.Context, original *kgo.Record, reason string, cause error) error {
	if original == nil || cause == nil {
		return errors.New("DLQ publication requires a record and its processing error")
	}
	headers := make([]kgo.RecordHeader, 0, len(original.Headers)+6)
	for _, header := range original.Headers {
		headers = append(headers, kgo.RecordHeader{Key: header.Key, Value: bytes.Clone(header.Value)})
	}
	for _, header := range []struct{ key, value string }{
		{"dlq.reason", reason},
		{"dlq.error", cause.Error()},
		{"dlq.original_topic", original.Topic},
		{"dlq.original_partition", strconv.FormatInt(int64(original.Partition), 10)},
		{"dlq.original_offset", strconv.FormatInt(original.Offset, 10)},
		{"dlq.occurred_at", time.Now().UTC().Format(time.RFC3339Nano)},
	} {
		headers = append(headers, kgo.RecordHeader{Key: header.key, Value: []byte(header.value)})
	}
	record := &kgo.Record{
		Topic: p.topic, Key: bytes.Clone(original.Key), Value: bytes.Clone(original.Value),
		Headers: headers, Timestamp: original.Timestamp,
	}
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	if err := p.client.ProduceSync(ctx, record).FirstErr(); err != nil {
		return fmt.Errorf("publish command to DLQ: %w", err)
	}
	return nil
}
