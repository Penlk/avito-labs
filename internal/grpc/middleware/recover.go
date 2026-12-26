package middleware

import (
	"context"
	"fmt"
	"runtime/debug"

	"google.golang.org/grpc"

	"github.com/Penlk/avito-labs/internal/grpc/domainerror"
)

type panicError struct {
	value any
	stack string
}

func (e *panicError) Error() string { return fmt.Sprintf("panic: %v", e.value) }

func Recover() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		defer func() {
			if value := recover(); value != nil {
				resp = nil
				err = domainerror.Status(&panicError{value: value, stack: string(debug.Stack())})
			}
		}()
		return handler(ctx, req)
	}
}
