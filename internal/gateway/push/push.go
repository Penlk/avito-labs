package push

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pushv1 "github.com/Penlk/avito-labs/internal/generated/push/v1"
)

type gateway struct {
	client  pushClient
	timeout time.Duration
}

func NewGateway(client pushClient, timeout time.Duration) *gateway {
	return &gateway{client: client, timeout: timeout}
}

func (g *gateway) Push(ctx context.Context, request Request) (Response, error) {
	body, err := toProto(request)
	if err != nil {
		return Response{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()
	response, err := g.client.SendPush(ctx, body)
	if err != nil {
		return Response{}, mapError(err)
	}
	if response == nil || response.AcceptedAt == nil {
		return Response{}, fmt.Errorf("decode push response: accepted_at is required")
	}
	if err := response.AcceptedAt.CheckValid(); err != nil {
		return Response{}, fmt.Errorf("decode push response: invalid accepted_at: %w", err)
	}
	return Response{MessageId: response.MessageId, AcceptedAt: response.AcceptedAt.AsTime()}, nil
}

func toProto(request Request) (*pushv1.SendPushRequest, error) {
	var kind pushv1.PushKind
	switch request.Kind {
	case requestPositionKind:
		kind = pushv1.PushKind_PUSH_KIND_REQUEST_POSITION
	case "TRIP_CREATED":
		kind = pushv1.PushKind_PUSH_KIND_TRIP_CREATED
	case "TRIP_COMPLETED":
		kind = pushv1.PushKind_PUSH_KIND_TRIP_COMPLETED
	default:
		return nil, fmt.Errorf("unknown push kind %q: %w", request.Kind, ErrInvalidRequest)
	}
	result := &pushv1.SendPushRequest{
		RequestId: request.RequestId, RecipientId: request.RecipientId, Kind: kind,
		Data: map[string]string{"trip_id": request.Data.TripId.String()},
	}
	if request.Title != nil {
		result.Title = *request.Title
	}
	if request.Body != nil {
		result.Body = *request.Body
	}
	return result, nil
}

func mapError(err error) error {
	switch status.Code(err) {
	case codes.InvalidArgument:
		return fmt.Errorf("send push: %w: %w", ErrInvalidRequest, err)
	case codes.Unavailable:
		return fmt.Errorf("send push: %w: %w", ErrUnavailable, err)
	case codes.ResourceExhausted:
		return fmt.Errorf("send push: %w: %w", TooManyRequests{}, err)
	case codes.DeadlineExceeded:
		return fmt.Errorf("send push: %w: %w", context.DeadlineExceeded, err)
	case codes.Canceled:
		return fmt.Errorf("send push: %w: %w", context.Canceled, err)
	default:
		return fmt.Errorf("send push: %w", err)
	}
}
