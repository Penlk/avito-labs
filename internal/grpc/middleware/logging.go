package middleware

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Penlk/avito-labs/internal/grpc/domainerror"
)

func Logging(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		started := time.Now()
		resp, err := handler(ctx, req)
		code := status.Code(err)
		attrs := []slog.Attr{
			slog.String("method", info.FullMethod), slog.Int("rpc.grpc.status_code", int(code)),
			slog.Int64("duration_ms", time.Since(started).Milliseconds()),
		}
		level := slog.LevelInfo
		switch code {
		case codes.Internal, codes.Unknown, codes.DataLoss, codes.Unavailable:
			level = slog.LevelError
			attrs = append(attrs, slog.Any("error", domainerror.Original(err)))
		}
		var panicErr *panicError
		if errors.As(err, &panicErr) {
			attrs = append(attrs, slog.String("stack", panicErr.stack))
		}
		logger.LogAttrs(ctx, level, "gRPC request handled", attrs...)
		return resp, err
	}
}
