package grpc_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	domain "github.com/Penlk/avito-labs/internal/domain/trip"
	"github.com/Penlk/avito-labs/internal/domain/validation"
	tripv1 "github.com/Penlk/avito-labs/internal/generated/trip/v1"
	transport "github.com/Penlk/avito-labs/internal/grpc"
	"github.com/Penlk/avito-labs/internal/grpc/middleware"
	"github.com/Penlk/avito-labs/internal/infra/telemetry"
)

type logBuffer struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (b *logBuffer) Write(value []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.Write(value)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.String()
}

func TestInterceptors(t *testing.T) {
	const parentTraceID = "11111111111111111111111111111111"
	const parentSpanID = "2222222222222222"
	for _, tt := range []struct {
		name  string
		err   error
		panic bool
		code  codes.Code
	}{
		{name: "success", code: codes.OK},
		{name: "validation", err: validation.Error{Field: "price", Reason: "negative"}, code: codes.InvalidArgument},
		{name: "internal", err: errors.New("private database details"), code: codes.Internal},
		{name: "panic", panic: true, code: codes.Internal},
	} {
		t.Run(tt.name, func(t *testing.T) {
			d := newDependencies(t)
			exporter := tracetest.NewInMemoryExporter()
			traces := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
			reader := sdkmetric.NewManualReader()
			metrics := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			t.Cleanup(func() {
				ctx := context.WithoutCancel(t.Context())
				if err := errors.Join(traces.Shutdown(ctx), metrics.Shutdown(ctx)); err != nil {
					t.Error(err)
				}
			})
			instruments, err := telemetry.NewGRPCMetrics(metrics.Meter("test"))
			if err != nil {
				t.Fatal(err)
			}
			var logs logBuffer
			logger, err := telemetry.NewLogger(&logs, "debug", "trip-service")
			if err != nil {
				t.Fatal(err)
			}
			contexts := make(chan trace.SpanContext, 1)
			d.getter.EXPECT().Get(gomock.Any(), uuid.MustParse(tripID)).DoAndReturn(
				func(ctx context.Context, _ uuid.UUID) (domain.Trip, error) {
					contexts <- trace.SpanContextFromContext(ctx)
					if tt.panic {
						panic("private panic details")
					}
					return d.trip, tt.err
				})
			server := transport.NewServer(d.handler,
				middleware.Tracing(traces.Tracer("test")), middleware.Logging(logger),
				middleware.Metrics(instruments.Duration, instruments.ActiveRequests), middleware.Recover())
			conn := startServer(t, server)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			ctx = metadata.NewOutgoingContext(ctx, metadata.Pairs(
				"traceparent", "00-"+parentTraceID+"-"+parentSpanID+"-01", "tracestate", "vendor=opaque"))
			_, err = tripv1.NewTripServiceClient(conn).GetTrip(ctx, &tripv1.GetTripRequest{TripId: tripID})
			if status.Code(err) != tt.code || err != nil && strings.Contains(err.Error(), "private") {
				t.Fatalf("unexpected client error: %v", err)
			}
			spanContext := <-contexts
			if spanContext.TraceID().String() != parentTraceID || spanContext.SpanID().String() == parentSpanID {
				t.Fatalf("trace context was not propagated: %v", spanContext)
			}
			spans := exporter.GetSpans()
			if len(spans) != 1 || spans[0].SpanKind != trace.SpanKindServer ||
				spans[0].Name != tripv1.TripService_GetTrip_FullMethodName || !spans[0].Parent.IsRemote() ||
				spans[0].SpanContext.TraceState().String() != "vendor=opaque" {
				t.Fatalf("unexpected spans: %v", spans)
			}
			if tt.code != codes.OK && spans[0].Status.Code != otelcodes.Error {
				t.Fatalf("error was not recorded in span: %v", spans[0])
			}
			if strings.Count(logs.String(), "\n") != 1 {
				t.Fatalf("expected one request log, got %s", logs.String())
			}
			var record map[string]any
			if err := json.Unmarshal([]byte(logs.String()), &record); err != nil {
				t.Fatal(err)
			}
			if record["trace_id"] != parentTraceID || record["span_id"] != spanContext.SpanID().String() ||
				record["rpc.grpc.status_code"] != float64(tt.code) {
				t.Fatalf("invalid log: %v", record)
			}
			if tt.err != nil && tt.code == codes.Internal && record["error"] != tt.err.Error() {
				t.Fatalf("original error was not logged: %v", record)
			}
			stack, _ := record["stack"].(string)
			if tt.panic && (stack == "" || record["level"] != "ERROR") {
				t.Fatalf("panic stack was not logged: %v", record)
			}
			var collected metricdata.ResourceMetrics
			if err := reader.Collect(t.Context(), &collected); err != nil {
				t.Fatal(err)
			}
			checkRPCMetrics(t, collected, tt.code)
		})
	}
}

func checkRPCMetrics(t *testing.T, data metricdata.ResourceMetrics, code codes.Code) {
	t.Helper()
	var durationFound, activeFound bool
	for _, scope := range data.ScopeMetrics {
		for _, metric := range scope.Metrics {
			switch value := metric.Data.(type) {
			case metricdata.Histogram[float64]:
				if metric.Name != "rpc.server.duration" {
					continue
				}
				durationFound = true
				if len(value.DataPoints) != 1 || value.DataPoints[0].Count != 1 || metric.Unit != "s" {
					t.Fatalf("invalid duration metric: %v", metric)
				}
				attrs := value.DataPoints[0].Attributes
				method, _ := attrs.Value(attribute.Key("rpc.method"))
				status, _ := attrs.Value(attribute.Key("rpc.grpc.status_code"))
				if method.AsString() != getTripMethod || status.AsInt64() != int64(code) {
					t.Fatalf("invalid duration labels: %v", attrs)
				}
			case metricdata.Sum[int64]:
				if metric.Name != "rpc.server.active_requests" {
					continue
				}
				activeFound = true
				if len(value.DataPoints) != 1 || value.DataPoints[0].Value != 0 {
					t.Fatalf("active requests did not return to zero: %v", metric)
				}
			}
		}
	}
	if !durationFound || !activeFound {
		t.Fatalf("missing gRPC metrics: %v", data)
	}
}
