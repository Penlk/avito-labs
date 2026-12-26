package telemetry

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type KafkaMetrics struct {
	duration metric.Float64Histogram
	consumed metric.Int64Counter
}

func NewKafkaMetrics(meter metric.Meter) (*KafkaMetrics, error) {
	duration, err := meter.Float64Histogram("messaging.publish.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("publish duration histogram: %w", err)
	}
	consumed, err := meter.Int64Counter("tripgo.commands.consumed")
	if err != nil {
		return nil, fmt.Errorf("commands consumed counter: %w", err)
	}
	return &KafkaMetrics{duration: duration, consumed: consumed}, nil
}

func (m *KafkaMetrics) Published(ctx context.Context, topic string, elapsed time.Duration) {
	m.duration.Record(ctx, elapsed.Seconds(), metric.WithAttributes(attribute.String("messaging.destination.name", topic)))
}

func (m *KafkaMetrics) Consumed(ctx context.Context, result string) {
	m.consumed.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

func RegisterConsumerLag(meter metric.Meter, reader consumerLagReader) error {
	_, err := meter.Int64ObservableGauge("tripgo.consumer.lag",
		metric.WithInt64Callback(func(ctx context.Context, observer metric.Int64Observer) error {
			lag, err := reader.Lag(ctx)
			if err != nil {
				otel.Handle(fmt.Errorf("observe consumer lag: %w", err))
				return nil
			}
			observer.Observe(lag)
			return nil
		}))
	if err != nil {
		return fmt.Errorf("consumer lag gauge: %w", err)
	}
	return nil
}
