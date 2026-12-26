package push

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"

	pushv1 "github.com/Penlk/avito-labs/internal/generated/push/v1"
)

type limitedClient struct {
	client    pushClient
	limiter   tokenLimiter
	decisions metric.Int64Counter
}

func NewLimitedClient(client pushClient, limiter tokenLimiter, meter metric.Meter) (*limitedClient, error) {
	decisions, err := meter.Int64Counter("tripgo.ratelimit.decisions")
	if err != nil {
		return nil, fmt.Errorf("rate limit decisions counter: %w", err)
	}
	return &limitedClient{client: client, limiter: limiter, decisions: decisions}, nil
}

func (c *limitedClient) SendPush(ctx context.Context, request *pushv1.SendPushRequest, opts ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
	err := c.limiter.Wait(ctx)
	result := "allowed"
	if err != nil {
		result = "canceled"
	}
	c.decisions.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
	if err != nil {
		return nil, err
	}
	return c.client.SendPush(ctx, request, opts...)
}
