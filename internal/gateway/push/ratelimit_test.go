package push_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Penlk/avito-labs/internal/gateway/push"
	pushv1 "github.com/Penlk/avito-labs/internal/generated/push/v1"
	"github.com/Penlk/avito-labs/internal/infra/ratelimit"
)

func TestRateLimitAppliesToEveryRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := NewMockpushClient(gomock.NewController(t))
		limiter, err := ratelimit.New(1, 1)
		if err != nil {
			t.Fatal(err)
		}
		limited, err := push.NewLimitedClient(client, limiter, noop.NewMeterProvider().Meter("test"))
		if err != nil {
			t.Fatal(err)
		}
		calls := 0
		start := time.Now()
		client.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, _ *pushv1.SendPushRequest, _ ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
				if elapsed := time.Since(start); elapsed != time.Duration(calls)*time.Second {
					t.Errorf("attempt %d at %v", calls+1, elapsed)
				}
				calls++
				if calls < 3 {
					return nil, status.Error(codes.Unavailable, "offline")
				}
				return accepted(), nil
			}).Times(3)
		gateway := push.NewGateway(push.NewRetryingClient(limited, retryPolicy(t)), 3*time.Second)
		if _, err := gateway.Push(t.Context(), request()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestRateLimitSharesTaskDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := NewMockpushClient(gomock.NewController(t))
		limiter, err := ratelimit.New(1, 1)
		if err != nil {
			t.Fatal(err)
		}
		limited, err := push.NewLimitedClient(client, limiter, noop.NewMeterProvider().Meter("test"))
		if err != nil {
			t.Fatal(err)
		}
		// Only the first call reaches the transport. Its retry must wait for a token.
		client.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, status.Error(codes.Unavailable, "offline"))
		gateway := push.NewGateway(push.NewRetryingClient(limited, retryPolicy(t)), 350*time.Millisecond)
		start := time.Now()
		_, err = gateway.Push(t.Context(), request())
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 350*time.Millisecond {
			t.Fatalf("task budget exceeded: elapsed=%v err=%v", time.Since(start), err)
		}
	})
}

func TestRateLimitDecisions(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		if err := provider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Error(err)
		}
	})
	ctrl := gomock.NewController(t)
	client := NewMockpushClient(ctrl)
	limiter := NewMocktokenLimiter(ctrl)
	limited, err := push.NewLimitedClient(client, limiter, provider.Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	req := &pushv1.SendPushRequest{RequestId: "request-42"}
	option := grpc.WaitForReady(true)
	gomock.InOrder(
		limiter.EXPECT().Wait(gomock.Any()).Return(nil),
		client.EXPECT().SendPush(gomock.Any(), req, option).Return(accepted(), nil),
		limiter.EXPECT().Wait(gomock.Any()).Return(context.Canceled),
		limiter.EXPECT().Wait(gomock.Any()).Return(context.DeadlineExceeded),
	)
	if _, err := limited.SendPush(t.Context(), req, option); err != nil {
		t.Fatal(err)
	}
	for _, cause := range []error{context.Canceled, context.DeadlineExceeded} {
		response, err := limited.SendPush(t.Context(), req)
		if response != nil || !errors.Is(err, cause) {
			t.Fatalf("got response=%v err=%v", response, err)
		}
	}
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	for _, scope := range data.ScopeMetrics {
		for _, value := range scope.Metrics {
			if value.Name != "tripgo.ratelimit.decisions" {
				continue
			}
			counts := map[string]int64{}
			for _, point := range value.Data.(metricdata.Sum[int64]).DataPoints {
				result, _ := point.Attributes.Value(attribute.Key("result"))
				counts[result.AsString()] = point.Value
			}
			if len(counts) != 2 || counts["allowed"] != 1 || counts["canceled"] != 2 {
				t.Fatalf("unexpected rate limit decisions: %v", counts)
			}
			return
		}
	}
	t.Fatal("rate limit decisions metric was not exported")
}
