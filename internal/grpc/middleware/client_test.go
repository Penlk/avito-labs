package middleware_test

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pushv1 "github.com/Penlk/avito-labs/internal/generated/push/v1"
	"github.com/Penlk/avito-labs/internal/grpc/middleware"
	"github.com/Penlk/avito-labs/internal/infra/telemetry"
)

func TestClientObservability(t *testing.T) {
	for _, code := range []codes.Code{codes.OK, codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted} {
		t.Run(code.String(), func(t *testing.T) {
			exporter := tracetest.NewInMemoryExporter()
			traces := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
			reader := sdkmetric.NewManualReader()
			metrics := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			t.Cleanup(func() {
				ctx := context.WithoutCancel(t.Context())
				if err := traces.Shutdown(ctx); err != nil {
					t.Error(err)
				}
				if err := metrics.Shutdown(ctx); err != nil {
					t.Error(err)
				}
			})
			instruments, err := telemetry.NewGRPCMetrics(metrics.Meter("test"))
			if err != nil {
				t.Fatal(err)
			}
			tracer := traces.Tracer("test")
			ctx, parent := tracer.Start(t.Context(), "push.request")
			original := metadata.Pairs("x-test", "keep", "traceparent", "stale", "tracestate", "stale")
			ctx = metadata.NewOutgoingContext(ctx, original)
			invoke := func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
				md, _ := metadata.FromOutgoingContext(ctx)
				if values := md.Get("x-test"); len(values) != 1 || values[0] != "keep" {
					t.Error("caller metadata was lost")
				}
				carrier := propagation.MapCarrier{}
				for _, key := range []string{"traceparent", "tracestate"} {
					if values := md.Get(key); len(values) > 0 {
						carrier.Set(key, values[0])
					}
				}
				remote := propagation.TraceContext{}.Extract(t.Context(), carrier)
				remoteSpan := trace.SpanContextFromContext(remote)
				current := trace.SpanContextFromContext(ctx)
				if !remoteSpan.IsRemote() || remoteSpan.TraceID() != parent.SpanContext().TraceID() ||
					remoteSpan.SpanID() != current.SpanID() || remoteSpan.SpanID() == parent.SpanContext().SpanID() {
					t.Fatalf("outgoing context is invalid: %v", remoteSpan)
				}
				if len(md.Get("tracestate")) != 0 {
					t.Error("stale tracestate was retained")
				}
				return status.Error(code, "upstream response")
			}
			metricCall := func(
				ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, opts ...grpc.CallOption,
			) error {
				return middleware.ClientMetrics(instruments.ClientDuration)(ctx, method, req, reply, conn, invoke, opts...)
			}
			err = middleware.ClientTracing(tracer)(ctx, pushv1.PushService_SendPush_FullMethodName,
				nil, nil, nil, metricCall)
			parent.End()
			if status.Code(err) != code || original.Get("traceparent")[0] != "stale" {
				t.Fatalf("caller state or RPC status changed: %v", err)
			}
			var clientSpan tracetest.SpanStub
			for _, span := range exporter.GetSpans() {
				if span.SpanKind == trace.SpanKindClient {
					clientSpan = span
				}
			}
			if clientSpan.Name != pushv1.PushService_SendPush_FullMethodName ||
				clientSpan.Parent.SpanID() != parent.SpanContext().SpanID() {
				t.Fatalf("missing client span: %v", clientSpan)
			}
			if code != codes.OK && clientSpan.Status.Code != otelcodes.Error {
				t.Fatal("RPC error was not recorded in the client span")
			}
			var collected metricdata.ResourceMetrics
			if err := reader.Collect(t.Context(), &collected); err != nil {
				t.Fatal(err)
			}
			checkClientMetrics(t, collected, code)
		})
	}
}

func checkClientMetrics(t *testing.T, collected metricdata.ResourceMetrics, code codes.Code) {
	t.Helper()
	found := false
	for _, scope := range collected.ScopeMetrics {
		for _, metric := range scope.Metrics {
			if metric.Name != "rpc.client.duration" {
				continue
			}
			found = true
			data := metric.Data.(metricdata.Histogram[float64])
			if len(data.DataPoints) != 1 || data.DataPoints[0].Count != 1 || metric.Unit != "s" {
				t.Fatalf("unexpected client duration: %v", metric)
			}
			attrs := data.DataPoints[0].Attributes
			method, _ := attrs.Value(attribute.Key("rpc.method"))
			status, _ := attrs.Value(attribute.Key("rpc.grpc.status_code"))
			if method.AsString() != "SendPush" || status.AsInt64() != int64(code) {
				t.Fatalf("client metric labels=%v", attrs)
			}
		}
	}
	if !found {
		t.Fatal("client duration metric was not recorded")
	}
}
