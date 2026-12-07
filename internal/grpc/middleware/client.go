package middleware

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	grpccodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func ClientTracing(tracer trace.Tracer) grpc.UnaryClientInterceptor {
	return func(
		ctx context.Context, method string, req, reply any, conn *grpc.ClientConn,
		invoke grpc.UnaryInvoker, opts ...grpc.CallOption,
	) error {
		ctx, span := tracer.Start(ctx, method, trace.WithSpanKind(trace.SpanKindClient),
			trace.WithAttributes(rpcAttributes(method)...))
		defer span.End()
		md, _ := metadata.FromOutgoingContext(ctx)
		md = md.Copy()
		md.Delete("traceparent")
		md.Delete("tracestate")
		carrier := propagation.MapCarrier{}
		propagation.TraceContext{}.Inject(ctx, carrier)
		for key, value := range carrier {
			md.Set(key, value)
		}
		err := invoke(metadata.NewOutgoingContext(ctx, md), method, req, reply, conn, opts...)
		code := status.Code(err)
		span.SetAttributes(attribute.Int("rpc.grpc.status_code", int(code)))
		if code != grpccodes.OK {
			span.SetStatus(codes.Error, code.String())
			span.RecordError(err)
		}
		return err
	}
}

func ClientMetrics(duration metric.Float64Histogram) grpc.UnaryClientInterceptor {
	return func(
		ctx context.Context, method string, req, reply any, conn *grpc.ClientConn,
		invoke grpc.UnaryInvoker, opts ...grpc.CallOption,
	) error {
		started := time.Now()
		err := invoke(ctx, method, req, reply, conn, opts...)
		attrs := append(rpcAttributes(method), attribute.Int("rpc.grpc.status_code", int(status.Code(err))))
		duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(attrs...))
		return err
	}
}
