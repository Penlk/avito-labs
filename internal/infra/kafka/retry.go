package kafka

import (
	"context"
	"errors"
	"net"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Penlk/avito-labs/internal/infra/retry"
)

type retryingProducer struct {
	client recordProducer
	policy *retry.Policy
}

func NewRetryingProducer(client recordProducer, policy *retry.Policy) *retryingProducer {
	return &retryingProducer{client: client, policy: policy}
}

func (p *retryingProducer) ProduceSync(ctx context.Context, records ...*kgo.Record) kgo.ProduceResults {
	// Current publishers send one record. Per-record retries also avoid resending
	// successful records if this adapter is used with a batch later.
	results := make(kgo.ProduceResults, 0, len(records))
	for _, record := range records {
		err := p.policy.Do(ctx, func(ctx context.Context) error {
			return p.client.ProduceSync(ctx, record).FirstErr()
		}, classifyPublishError)
		results = append(results, kgo.ProduceResult{Record: record, Err: err})
	}
	return results
}

func classifyPublishError(err error) retry.Decision {
	if errors.Is(err, context.Canceled) {
		return retry.Decision{}
	}
	var networkError net.Error
	return retry.Decision{Retry: kerr.IsRetriable(err) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, kgo.ErrRecordRetries) || errors.Is(err, kgo.ErrRecordTimeout) ||
		errors.As(err, &networkError) && networkError.Timeout()}
}
