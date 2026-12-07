package kafka

import (
	"context"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

type observedProducer struct {
	client   recordProducer
	observer publishObserver
	tracer   trace.Tracer
}

func NewObservedProducer(client recordProducer, observer publishObserver, tracer trace.Tracer) *observedProducer {
	return &observedProducer{client: client, observer: observer, tracer: tracer}
}

func (p *observedProducer) ProduceSync(ctx context.Context, records ...*kgo.Record) kgo.ProduceResults {
	ctx, span := p.tracer.Start(ctx, "kafka publish", trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.operation.name", "publish")))
	defer span.End()
	if len(records) == 1 {
		span.SetAttributes(attribute.String("messaging.destination.name", records[0].Topic))
	}
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	for _, record := range records {
		headers := make([]kgo.RecordHeader, 0, len(record.Headers)+len(carrier))
		for _, header := range record.Headers {
			if header.Key != "traceparent" && header.Key != "tracestate" {
				headers = append(headers, header)
			}
		}
		for key, value := range carrier {
			headers = append(headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
		}
		record.Headers = headers
	}
	started := time.Now()
	results := p.client.ProduceSync(ctx, records...)
	elapsed := time.Since(started)
	if err := results.FirstErr(); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "publish failed")
	}
	topics := make(map[string]bool)
	for _, record := range records {
		if !topics[record.Topic] {
			p.observer.Published(ctx, record.Topic, elapsed)
			topics[record.Topic] = true
		}
	}
	return results
}
