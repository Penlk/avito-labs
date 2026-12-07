package tripcommands

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

type tracedHandler struct {
	handler recordHandler
	tracer  trace.Tracer
}

func Tracing(handler recordHandler, tracer trace.Tracer) *tracedHandler {
	return &tracedHandler{handler: handler, tracer: tracer}
}

func (h *tracedHandler) Handle(ctx context.Context, record *kgo.Record) error {
	carrier := propagation.MapCarrier{}
	if record != nil {
		for _, header := range record.Headers {
			if header.Key == "traceparent" || header.Key == "tracestate" {
				carrier.Set(header.Key, string(header.Value))
			}
		}
	}
	ctx = propagation.TraceContext{}.Extract(ctx, carrier)
	ctx, span := h.tracer.Start(ctx, "kafka process", trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.operation.name", "process")))
	defer span.End()
	if record != nil {
		span.SetAttributes(attribute.String("messaging.destination.name", record.Topic),
			attribute.Int("messaging.destination.partition.id", int(record.Partition)),
			attribute.Int64("messaging.kafka.message.offset", record.Offset))
	}
	if err := h.handler.Handle(ctx, record); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "command processing failed")
		return err
	}
	return nil
}
