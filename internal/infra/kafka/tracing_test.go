package kafka_test

import (
	"context"
	"errors"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/mock/gomock"

	"github.com/Penlk/avito-labs/internal/consumer/tripcommands"
	"github.com/Penlk/avito-labs/internal/infra/kafka"
)

type tracedCommandFunc func(context.Context, *kgo.Record) error

func (f tracedCommandFunc) Handle(ctx context.Context, record *kgo.Record) error {
	return f(ctx, record)
}

func TestKafkaPublishAndConsumeContinueOneTrace(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() {
		if err := provider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Error(err)
		}
	})
	tracer := provider.Tracer("test")
	state, err := trace.ParseTraceState("vendor=value")
	if err != nil {
		t.Fatal(err)
	}
	parent := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: trace.FlagsSampled, TraceState: state, Remote: true,
	})
	ctx := trace.ContextWithRemoteSpanContext(t.Context(), parent)
	record := &kgo.Record{Topic: "commands", Partition: 2, Offset: 3, Headers: []kgo.RecordHeader{
		{Key: "content-type", Value: []byte(jsonContentType)}, {Key: "traceparent", Value: []byte("stale")},
	}}
	ctrl := gomock.NewController(t)
	client, observer := NewMockrecordProducer(ctrl), NewMockpublishObserver(ctrl)
	client.EXPECT().ProduceSync(gomock.Any(), record).Return(kgo.ProduceResults{{Record: record}})
	observer.EXPECT().Published(gomock.Any(), record.Topic, gomock.Any())
	if err := kafka.NewObservedProducer(client, observer, tracer).ProduceSync(ctx, record).FirstErr(); err != nil {
		t.Fatal(err)
	}
	var consumed trace.SpanContext
	handler := tripcommands.Tracing(tracedCommandFunc(func(ctx context.Context, _ *kgo.Record) error {
		consumed = trace.SpanContextFromContext(ctx)
		return nil
	}), tracer)
	if err := handler.Handle(t.Context(), record); err != nil {
		t.Fatal(err)
	}
	spans := recorder.Ended()
	if len(spans) != 2 || spans[0].SpanKind() != trace.SpanKindProducer || spans[1].SpanKind() != trace.SpanKindConsumer {
		t.Fatalf("expected publish and consume spans, got %v", spans)
	}
	if !spans[0].Parent().Equal(parent) || spans[1].Parent().SpanID() != spans[0].SpanContext().SpanID() ||
		!spans[1].Parent().IsRemote() || consumed.TraceID() != parent.TraceID() || consumed.TraceState().String() != "vendor=value" {
		t.Fatal("Kafka headers did not connect publication and processing to the incoming trace")
	}
	headers := propagation.MapCarrier{}
	for _, header := range record.Headers {
		if headers.Get(header.Key) != "" {
			t.Fatalf("duplicate header %s", header.Key)
		}
		headers.Set(header.Key, string(header.Value))
	}
	if headers.Get("content-type") != jsonContentType || headers.Get("tracestate") != "vendor=value" {
		t.Fatalf("lost business headers or tracestate: %v", headers)
	}
}

func TestKafkaTracingRecordsPublicationFailure(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() {
		if err := provider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Error(err)
		}
	})
	ctrl := gomock.NewController(t)
	client, observer := NewMockrecordProducer(ctrl), NewMockpublishObserver(ctrl)
	cause := errors.New("broker unavailable")
	record := &kgo.Record{Topic: "events"}
	client.EXPECT().ProduceSync(gomock.Any(), record).Return(kgo.ProduceResults{{Record: record, Err: cause}})
	observer.EXPECT().Published(gomock.Any(), record.Topic, gomock.Any())
	err := kafka.NewObservedProducer(client, observer, provider.Tracer("test")).ProduceSync(t.Context(), record).FirstErr()
	spans := recorder.Ended()
	if !errors.Is(err, cause) || len(spans) != 1 || spans[0].Status().Code != codes.Error || len(spans[0].Events()) == 0 {
		t.Fatalf("publication failure lost its error or error span: err=%v spans=%v", err, spans)
	}
}

func TestKafkaConsumeStartsTraceWithoutValidParentAndRecordsFailure(t *testing.T) {
	for _, header := range []string{"", "invalid"} {
		t.Run("traceparent="+header, func(t *testing.T) {
			recorder := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
			t.Cleanup(func() {
				if err := provider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
					t.Error(err)
				}
			})
			cause := errors.New("invalid command")
			handler := tripcommands.Tracing(tracedCommandFunc(func(ctx context.Context, _ *kgo.Record) error {
				if !trace.SpanContextFromContext(ctx).IsValid() {
					t.Error("handler received no span")
				}
				return cause
			}), provider.Tracer("test"))
			err := handler.Handle(t.Context(), &kgo.Record{
				Topic:   "commands",
				Headers: []kgo.RecordHeader{{Key: "traceparent", Value: []byte(header)}},
			})
			spans := recorder.Ended()
			if !errors.Is(err, cause) || len(spans) != 1 || spans[0].Parent().IsValid() ||
				spans[0].Status().Code != codes.Error || len(spans[0].Events()) == 0 {
				t.Fatalf("processing failure lost its error or root error span: err=%v spans=%v", err, spans)
			}
		})
	}
}
