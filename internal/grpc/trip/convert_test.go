package trip_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	domain "github.com/Penlk/avito-labs/internal/domain/trip"
	"github.com/Penlk/avito-labs/internal/domain/trip/vo"
	tripv1 "github.com/Penlk/avito-labs/internal/generated/trip/v1"
	tripgrpc "github.com/Penlk/avito-labs/internal/grpc/trip"
)

func TestTripOptionalAndZeroTimes(t *testing.T) {
	zero := time.Time{}
	at := time.Date(2025, time.January, 2, 12, 0, 0, 123, time.FixedZone("test", 3*60*60))
	tests := []struct {
		name       string
		finishedAt *time.Time
		lastAt     *time.Time
		state      domain.TripStatusState
		wantStatus tripv1.TripStatus
	}{
		{"active", nil, nil, domain.ActiveState{}, tripv1.TripStatus_TRIP_STATUS_ACTIVE},
		{"completed", &at, &at, domain.CompletedState{}, tripv1.TripStatus_TRIP_STATUS_COMPLETED},
		{"zero optional times", &zero, &zero, domain.ActiveState{}, tripv1.TripStatus_TRIP_STATUS_ACTIVE},
		{"unspecified", nil, nil, nil, tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			value := domain.RestoreTrip(uuid.Nil, uuid.Nil, uuid.Nil, vo.Coordinates{}, tt.finishedAt,
				tt.lastAt, vo.Price{}, vo.Coordinates{}, zero, tt.state)
			result := tripgrpc.ToProto(*value)
			if result.Status != tt.wantStatus || result.StartedAt == nil || !result.StartedAt.AsTime().Equal(zero) {
				t.Fatalf("unexpected status or started_at: %v", result)
			}
			for _, pair := range []struct {
				actual *timestamppb.Timestamp
				want   *time.Time
			}{{result.FinishedAt, tt.finishedAt}, {result.LastPositionAt, tt.lastAt}} {
				if (pair.actual == nil) != (pair.want == nil) {
					t.Fatalf("optional timestamp presence lost: %v", result)
				}
				if pair.want != nil {
					if err := pair.actual.CheckValid(); err != nil {
						t.Fatal(err)
					}
					if !pair.actual.AsTime().Equal(*pair.want) {
						t.Fatalf("timestamp=%v, want %v", pair.actual, pair.want)
					}
				}
			}
		})
	}
}
