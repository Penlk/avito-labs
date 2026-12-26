package telemetry

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	domain "github.com/Penlk/avito-labs/internal/domain/outbox"
)

type OutboxMetrics struct {
	published metric.Int64Counter
	events    *Events
}

func NewOutboxMetrics(meter metric.Meter, stats outboxStats, events *Events) (*OutboxMetrics, error) {
	published, err := meter.Int64Counter("tripgo.outbox.published")
	if err != nil {
		return nil, fmt.Errorf("outbox published counter: %w", err)
	}
	pending, err := meter.Int64ObservableGauge("tripgo.outbox.pending")
	if err != nil {
		return nil, fmt.Errorf("outbox pending gauge: %w", err)
	}
	age, err := meter.Float64ObservableGauge("tripgo.outbox.age", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("outbox age gauge: %w", err)
	}
	_, err = meter.RegisterCallback(func(ctx context.Context, observer metric.Observer) error {
		count, seconds, err := stats.Stats(ctx)
		if err != nil {
			return err
		}
		observer.ObserveInt64(pending, count)
		observer.ObserveFloat64(age, seconds)
		return nil
	}, pending, age)
	if err != nil {
		return nil, fmt.Errorf("outbox metrics callback: %w", err)
	}
	return &OutboxMetrics{published: published, events: events}, nil
}

func (m *OutboxMetrics) Published(ctx context.Context, event domain.Event, err error) {
	result := "ok"
	if err != nil {
		result = "error"
		m.events.PublishFailed(ctx, event.AggregateID, err)
	} else {
		m.events.PublishSucceeded(ctx)
	}
	m.published.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}
