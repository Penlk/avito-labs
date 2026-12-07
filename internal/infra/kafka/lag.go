package kafka

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
)

type LagReader struct {
	client  lagClient
	topic   string
	group   string
	timeout time.Duration
}

func NewLagReader(client lagClient, topic, group string, timeout time.Duration) *LagReader {
	return &LagReader{client: client, topic: topic, group: group, timeout: timeout}
}

func (r *LagReader) Lag(ctx context.Context) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	ends, err := r.client.ListEndOffsets(ctx, r.topic)
	if err != nil {
		return 0, fmt.Errorf("list command end offsets: %w", err)
	}
	if err := ends.Error(); err != nil {
		return 0, fmt.Errorf("command end offsets: %w", err)
	}
	starts, err := r.client.ListStartOffsets(ctx, r.topic)
	if err != nil {
		return 0, fmt.Errorf("list command start offsets: %w", err)
	}
	if err := starts.Error(); err != nil {
		return 0, fmt.Errorf("command start offsets: %w", err)
	}
	commits, err := r.client.FetchOffsets(ctx, r.group)
	if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
		return 0, fmt.Errorf("fetch command group offsets: %w", err)
	}
	var lag int64
	for partition, end := range ends[r.topic] {
		start, found := starts.Lookup(r.topic, partition)
		if !found {
			return 0, fmt.Errorf("missing start offset for command partition %d", partition)
		}
		next := start.Offset
		if commit, found := commits.Lookup(r.topic, partition); found {
			if commit.Err != nil {
				return 0, fmt.Errorf("command partition %d commit: %w", partition, commit.Err)
			}
			next = max(next, commit.At)
		}
		lag += max(int64(0), end.Offset-next)
	}
	return lag, nil
}
