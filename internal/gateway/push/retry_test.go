package push_test

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/Penlk/avito-labs/internal/gateway/push"
	pushv1 "github.com/Penlk/avito-labs/internal/generated/push/v1"
	"github.com/Penlk/avito-labs/internal/infra/retry"
)

func retryPolicy(t *testing.T) *retry.Policy {
	t.Helper()
	p, err := retry.New(retry.Config{MaxAttempts: 3, Initial: 100 * time.Millisecond, Max: time.Second, Multiplier: 2})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestRetryingPushStatus(t *testing.T) {
	for _, tt := range []struct {
		code  codes.Code
		calls int
	}{
		{codes.Unavailable, 3},
		{codes.ResourceExhausted, 3},
		{codes.DeadlineExceeded, 3},
		{codes.InvalidArgument, 1},
		{codes.PermissionDenied, 1},
		{codes.Unauthenticated, 1},
		{codes.NotFound, 1},
		{codes.Canceled, 1},
		{codes.Internal, 1},
	} {
		t.Run(tt.code.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client := NewMockpushClient(gomock.NewController(t))
				cause := status.Error(tt.code, "failure")
				client.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, cause).Times(tt.calls)
				gateway := push.NewGateway(push.NewRetryingClient(client, retryPolicy(t)), time.Second)
				_, err := gateway.Push(t.Context(), request())
				if !errors.Is(err, cause) {
					t.Fatalf("cause lost: %v", err)
				}
			})
		})
	}
}

func TestRetryingPushRetryAfter(t *testing.T) {
	for _, trailer := range []bool{false, true} {
		for _, date := range []bool{false, true} {
			synctest.Test(t, func(t *testing.T) {
				client := NewMockpushClient(gomock.NewController(t))
				var first *pushv1.SendPushRequest
				value := "2"
				if date {
					value = time.Now().UTC().Add(2 * time.Second).Format(http.TimeFormat)
				}
				gomock.InOrder(
					client.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
						func(_ context.Context, req *pushv1.SendPushRequest, opts ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
							first = req
							for _, opt := range opts {
								switch option := opt.(type) {
								case grpc.HeaderCallOption:
									if !trailer {
										*option.HeaderAddr = metadata.Pairs("retry-after", value)
									}
								case grpc.TrailerCallOption:
									if trailer {
										*option.TrailerAddr = metadata.Pairs("retry-after", value)
									}
								}
							}
							return nil, status.Error(codes.ResourceExhausted, "limited")
						}),
					client.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
						func(_ context.Context, req *pushv1.SendPushRequest, _ ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
							if req != first {
								t.Error("request identity changed between attempts")
							}
							return accepted(), nil
						}),
				)
				start := time.Now()
				gateway := push.NewGateway(push.NewRetryingClient(client, retryPolicy(t)), 5*time.Second)
				if _, err := gateway.Push(t.Context(), request()); err != nil {
					t.Fatal(err)
				}
				if time.Since(start) != 2*time.Second {
					t.Fatalf("Retry-After ignored: %v", time.Since(start))
				}
			})
		}
	}
}

func TestRetryingPushTaskBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := NewMockpushClient(gomock.NewController(t))
		client.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, status.Error(codes.Unavailable, "offline"))
		gateway := push.NewGateway(push.NewRetryingClient(client, retryPolicy(t)), 50*time.Millisecond)
		start := time.Now()
		_, err := gateway.Push(t.Context(), request())
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 50*time.Millisecond {
			t.Fatalf("task budget exceeded: elapsed=%v err=%v", time.Since(start), err)
		}
	})
}

func TestRetryingPushSharedDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := NewMockpushClient(gomock.NewController(t))
		start := time.Now()
		client.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, _ *pushv1.SendPushRequest, _ ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
				deadline, _ := ctx.Deadline()
				if !deadline.Equal(start.Add(350 * time.Millisecond)) {
					t.Errorf("deadline reset: %v", deadline)
				}
				<-time.After(100 * time.Millisecond)
				return nil, status.Error(codes.Unavailable, "offline")
			}).Times(2)
		gateway := push.NewGateway(push.NewRetryingClient(client, retryPolicy(t)), 350*time.Millisecond)
		_, err := gateway.Push(t.Context(), request())
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 350*time.Millisecond {
			t.Fatalf("task budget exceeded: elapsed=%v err=%v", time.Since(start), err)
		}
	})
}
