package grpc_test

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	tripv1 "github.com/Penlk/avito-labs/internal/generated/trip/v1"
	transport "github.com/Penlk/avito-labs/internal/grpc"
)

func TestNilRequests(t *testing.T) {
	tests := []struct {
		name string
		call func(context.Context, *transport.Handler) error
	}{
		{"CreateTrip", func(ctx context.Context, h *transport.Handler) error {
			_, err := h.CreateTrip(ctx, nil)
			return err
		}},
		{getTripMethod, func(ctx context.Context, h *transport.Handler) error {
			_, err := h.GetTrip(ctx, nil)
			return err
		}},
		{"FinishTrip", func(ctx context.Context, h *transport.Handler) error {
			_, err := h.FinishTrip(ctx, nil)
			return err
		}},
		{"AddPosition", func(ctx context.Context, h *transport.Handler) error {
			_, err := h.AddPosition(ctx, nil)
			return err
		}},
		{"ListPositions", func(ctx context.Context, h *transport.Handler) error {
			_, err := h.ListPositions(ctx, nil)
			return err
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := newDependencies(t)
			if err := tt.call(t.Context(), d.handler); status.Code(err) != codes.InvalidArgument {
				t.Fatalf("expected InvalidArgument, got %v", err)
			}
		})
	}
}

func TestAddPositionValidation(t *testing.T) {
	tests := []struct {
		name   string
		change func(*tripv1.AddPositionRequest)
	}{
		{"invalid id", func(r *tripv1.AddPositionRequest) { r.TripId = "invalid" }},
		{"zero id", func(r *tripv1.AddPositionRequest) { r.TripId = "00000000-0000-0000-0000-000000000000" }},
		{"missing coordinates", func(r *tripv1.AddPositionRequest) { r.Coordinates = nil }},
		{"invalid coordinates", func(r *tripv1.AddPositionRequest) { r.Coordinates.Latitude = 91 }},
		{"missing time", func(r *tripv1.AddPositionRequest) { r.RecordedAt = nil }},
		{"invalid time", func(r *tripv1.AddPositionRequest) { r.RecordedAt.Nanos = -1 }},
		{"future time", func(r *tripv1.AddPositionRequest) {
			r.RecordedAt = timestamppb.New(time.Now().Add(2 * time.Minute))
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := newDependencies(t)
			req := d.addRequest()
			tt.change(req)
			if _, err := d.handler.AddPosition(t.Context(), req); status.Code(err) != codes.InvalidArgument {
				t.Fatalf("expected InvalidArgument, got %v", err)
			}
		})
	}
}

func TestListPositionsValidation(t *testing.T) {
	tests := []struct {
		name   string
		change func(*tripv1.ListPositionsRequest)
	}{
		{"invalid id", func(r *tripv1.ListPositionsRequest) { r.TripId = "invalid" }},
		{"negative limit", func(r *tripv1.ListPositionsRequest) { r.Limit = -1 }},
		{"invalid from", func(r *tripv1.ListPositionsRequest) { r.From = &timestamppb.Timestamp{Nanos: -1} }},
		{"invalid to", func(r *tripv1.ListPositionsRequest) { r.To = &timestamppb.Timestamp{Nanos: -1} }},
		{"reversed range", func(r *tripv1.ListPositionsRequest) {
			r.From = &timestamppb.Timestamp{Seconds: 2}
			r.To = &timestamppb.Timestamp{Seconds: 1}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := newDependencies(t)
			req := &tripv1.ListPositionsRequest{TripId: tripID}
			tt.change(req)
			if _, err := d.handler.ListPositions(t.Context(), req); status.Code(err) != codes.InvalidArgument {
				t.Fatalf("expected InvalidArgument, got %v", err)
			}
		})
	}
}
