package push_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Penlk/avito-labs/internal/gateway/push"
	pushv1 "github.com/Penlk/avito-labs/internal/generated/push/v1"
)

func request() push.Request {
	return push.NewRequest("request-42", uuid.NewString(), push.Data{TripId: uuid.New()})
}

func accepted() *pushv1.SendPushResponse {
	return &pushv1.SendPushResponse{
		MessageId:  "message-42",
		AcceptedAt: timestamppb.New(time.Date(2026, time.November, 22, 16, 42, 22, 0, time.UTC)),
	}
}

func TestPush(t *testing.T) {
	for _, tt := range []struct {
		name string
		kind pushv1.PushKind
	}{
		{"REQUEST_POSITION", pushv1.PushKind_PUSH_KIND_REQUEST_POSITION},
		{"TRIP_CREATED", pushv1.PushKind_PUSH_KIND_TRIP_CREATED},
		{"TRIP_COMPLETED", pushv1.PushKind_PUSH_KIND_TRIP_COMPLETED},
	} {
		t.Run(tt.name, func(t *testing.T) {
			client := NewMockpushClient(gomock.NewController(t))
			req := request()
			req.Kind = tt.name
			title, body := "Trip", "Update location"
			req.Title, req.Body = &title, &body
			client.EXPECT().SendPush(gomock.Any(), gomock.Any()).DoAndReturn(
				func(ctx context.Context, value *pushv1.SendPushRequest, _ ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
					deadline, ok := ctx.Deadline()
					if !ok || deadline.After(time.Now().Add(time.Second)) {
						t.Error("push call has no configured timeout")
					}
					if value.RequestId != req.RequestId || value.RecipientId != req.RecipientId || value.Kind != tt.kind ||
						value.Data["trip_id"] != req.Data.TripId.String() || value.Title != title || value.Body != body {
						t.Errorf("unexpected protobuf request: %v", value)
					}
					return accepted(), nil
				})
			result, err := push.NewGateway(client, time.Second).Push(t.Context(), req)
			if err != nil {
				t.Fatal(err)
			}
			expected := accepted()
			if result.MessageId != expected.MessageId || !result.AcceptedAt.Equal(expected.AcceptedAt.AsTime()) {
				t.Fatalf("unexpected response: %+v", result)
			}
		})
	}
}

func TestPushStatusErrors(t *testing.T) {
	tests := []struct {
		code  codes.Code
		cause error
	}{
		{codes.InvalidArgument, push.ErrInvalidRequest},
		{codes.Unavailable, push.ErrUnavailable},
		{codes.ResourceExhausted, nil},
		{codes.DeadlineExceeded, context.DeadlineExceeded},
		{codes.Canceled, context.Canceled},
		{codes.Internal, nil},
	}
	for _, tt := range tests {
		t.Run(tt.code.String(), func(t *testing.T) {
			client := NewMockpushClient(gomock.NewController(t))
			client.EXPECT().SendPush(gomock.Any(), gomock.Any()).Return(nil, status.Error(tt.code, "upstream failure"))
			result, err := push.NewGateway(client, time.Second).Push(t.Context(), request())
			if status.Code(err) != tt.code || tt.cause != nil && !errors.Is(err, tt.cause) {
				t.Fatalf("status or original cause lost: %v", err)
			}
			if tt.code == codes.ResourceExhausted {
				var limited push.TooManyRequests
				if !errors.As(err, &limited) || !limited.RetryAfter.IsZero() {
					t.Fatalf("expected rate limit with unknown retry time: %v", err)
				}
			}
			if result != (push.Response{}) {
				t.Fatalf("unexpected result on failure: %+v", result)
			}
		})
	}
}

func TestPushTimeout(t *testing.T) {
	for _, callerTimeout := range []time.Duration{0, 100 * time.Millisecond} {
		t.Run(callerTimeout.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client := NewMockpushClient(gomock.NewController(t))
				client.EXPECT().SendPush(gomock.Any(), gomock.Any()).DoAndReturn(
					func(ctx context.Context, _ *pushv1.SendPushRequest, _ ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
						<-ctx.Done()
						return nil, status.FromContextError(ctx.Err()).Err()
					})
				ctx := t.Context()
				expected := time.Second
				if callerTimeout > 0 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, callerTimeout)
					defer cancel()
					expected = callerTimeout
				}
				started := time.Now()
				_, err := push.NewGateway(client, time.Second).Push(ctx, request())
				if !errors.Is(err, context.DeadlineExceeded) || time.Since(started) != expected {
					t.Fatalf("timeout=%s err=%v, expected %s", time.Since(started), err, expected)
				}
			})
		})
	}
}

func TestPushCanceledContext(t *testing.T) {
	client := NewMockpushClient(gomock.NewController(t))
	client.EXPECT().SendPush(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, _ *pushv1.SendPushRequest, _ ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
			return nil, status.FromContextError(ctx.Err()).Err()
		})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := push.NewGateway(client, time.Second).Push(ctx, request())
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation lost: %v", err)
	}
}

func TestPushInvalidResponse(t *testing.T) {
	for _, tt := range []struct {
		name     string
		response *pushv1.SendPushResponse
	}{
		{"nil response", nil},
		{"missing time", &pushv1.SendPushResponse{}},
		{"invalid time", &pushv1.SendPushResponse{AcceptedAt: &timestamppb.Timestamp{Nanos: -1}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			client := NewMockpushClient(gomock.NewController(t))
			client.EXPECT().SendPush(gomock.Any(), gomock.Any()).Return(tt.response, nil)
			result, err := push.NewGateway(client, time.Second).Push(t.Context(), request())
			if err == nil || !strings.Contains(err.Error(), "decode push response") || result != (push.Response{}) {
				t.Fatalf("response=%+v err=%v", result, err)
			}
		})
	}
}

func TestPushUnknownKind(t *testing.T) {
	client := NewMockpushClient(gomock.NewController(t))
	req := request()
	req.Kind = "unknown"
	_, err := push.NewGateway(client, time.Second).Push(t.Context(), req)
	if !errors.Is(err, push.ErrInvalidRequest) {
		t.Fatalf("expected invalid request: %v", err)
	}
}
