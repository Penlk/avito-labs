package push

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pushv1 "github.com/Penlk/avito-labs/internal/generated/push/v1"
	"github.com/Penlk/avito-labs/internal/infra/retry"
)

type retryingClient struct {
	client pushClient
	policy *retry.Policy
}

func NewRetryingClient(client pushClient, policy *retry.Policy) *retryingClient {
	return &retryingClient{client: client, policy: policy}
}

func (c *retryingClient) SendPush(ctx context.Context, request *pushv1.SendPushRequest, opts ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
	var response *pushv1.SendPushResponse
	var headers, trailers metadata.MD
	err := c.policy.Do(ctx, func(ctx context.Context) error {
		headers, trailers = nil, nil
		options := append([]grpc.CallOption(nil), opts...)
		options = append(options, grpc.Header(&headers), grpc.Trailer(&trailers))
		var err error
		response, err = c.client.SendPush(ctx, request, options...)
		return err
	}, func(err error) retry.Decision {
		if errors.Is(err, context.DeadlineExceeded) {
			return retry.Decision{Retry: true}
		}
		switch status.Code(err) {
		case codes.Unavailable, codes.DeadlineExceeded:
			return retry.Decision{Retry: true}
		case codes.ResourceExhausted:
			return retry.Decision{Retry: true, Delay: retryAfter(headers, trailers)}
		default:
			return retry.Decision{}
		}
	})
	if err != nil {
		return nil, err
	}
	return response, nil
}

// gRPC carries the HTTP Retry-After value as response metadata.
func retryAfter(values ...metadata.MD) *time.Duration {
	for _, md := range values {
		for _, value := range md.Get("retry-after") {
			if seconds, err := strconv.ParseInt(value, 10, 64); err == nil && seconds >= 0 {
				if seconds > int64((1<<63-1)/time.Second) {
					continue
				}
				delay := time.Duration(seconds) * time.Second
				return &delay
			}
			if at, err := http.ParseTime(value); err == nil {
				delay := max(0, time.Until(at))
				return &delay
			}
		}
	}
	return nil
}
