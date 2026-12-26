package middleware

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

func Metrics(duration metric.Float64Histogram, active metric.Int64UpDownCounter) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler,
	) (resp any, err error) {
		started := time.Now()
		attrs := rpcAttributes(info.FullMethod)
		active.Add(ctx, 1, metric.WithAttributes(attrs...))
		defer func() {
			active.Add(ctx, -1, metric.WithAttributes(attrs...))
			attrs = append(attrs, attribute.Int("rpc.grpc.status_code", int(status.Code(err))))
			duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(attrs...))
		}()
		return handler(ctx, req)
	}
}
