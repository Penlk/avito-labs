package grpc_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Penlk/avito-labs/internal/domain/position"
	tripv1 "github.com/Penlk/avito-labs/internal/generated/trip/v1"
)

func TestListPositionsFilters(t *testing.T) {
	tests := []struct {
		name   string
		change func(*tripv1.ListPositionsRequest, time.Time)
		ids    []int64
	}{
		{"all", func(_ *tripv1.ListPositionsRequest, _ time.Time) {}, []int64{1, 2, 3}},
		{"from inclusive", func(r *tripv1.ListPositionsRequest, at time.Time) {
			r.From = timestamppb.New(at)
		}, []int64{2, 3}},
		{"to inclusive", func(r *tripv1.ListPositionsRequest, at time.Time) {
			r.To = timestamppb.New(at)
		}, []int64{1, 2}},
		{"exact time", func(r *tripv1.ListPositionsRequest, at time.Time) {
			r.From, r.To = timestamppb.New(at), timestamppb.New(at)
		}, []int64{2}},
		{"limit after filtering", func(r *tripv1.ListPositionsRequest, at time.Time) {
			r.From, r.Limit = timestamppb.New(at), 1
		}, []int64{2}},
		{"present epoch differs from missing time", func(r *tripv1.ListPositionsRequest, _ time.Time) {
			r.To = &timestamppb.Timestamp{}
		}, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := newDependencies(t)
			positions := []position.Position{
				*position.RestorePosition(1, uuid.MustParse(tripID), d.position.Coordinates(), d.at.Add(-time.Minute)),
				*position.RestorePosition(2, uuid.MustParse(tripID), d.position.Coordinates(), d.at),
				*position.RestorePosition(3, uuid.MustParse(tripID), d.position.Coordinates(), d.at.Add(time.Minute)),
			}
			d.lister.EXPECT().GetByTripId(gomock.Any(), uuid.MustParse(tripID)).Return(positions, nil)
			req := &tripv1.ListPositionsRequest{TripId: tripID}
			tt.change(req, d.at)
			result, err := d.handler.ListPositions(t.Context(), req)
			if err != nil {
				t.Fatal(err)
			}
			if len(result.Positions) != len(tt.ids) {
				t.Fatalf("positions=%v, want ids=%v", result.Positions, tt.ids)
			}
			for i, id := range tt.ids {
				if result.Positions[i].Id != id {
					t.Fatalf("position[%d].id=%d, want %d", i, result.Positions[i].Id, id)
				}
			}
		})
	}
}

func TestListPositionsEmptyRoute(t *testing.T) {
	d := newDependencies(t)
	d.lister.EXPECT().GetByTripId(gomock.Any(), uuid.MustParse(tripID)).Return(nil, nil)
	result, err := d.handler.ListPositions(t.Context(), &tripv1.ListPositionsRequest{TripId: tripID})
	if err != nil || result == nil || len(result.Positions) != 0 {
		t.Fatalf("response=%v err=%v", result, err)
	}
}
