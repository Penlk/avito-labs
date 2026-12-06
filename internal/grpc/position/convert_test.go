package position_test

import (
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Penlk/avito-labs/internal/domain/position"
	"github.com/Penlk/avito-labs/internal/domain/trip/vo"
	positiongrpc "github.com/Penlk/avito-labs/internal/grpc/position"
)

func TestPositionPreservesZeroTime(t *testing.T) {
	value := position.RestorePosition(42, uuid.Nil, vo.Coordinates{}, time.Time{})
	result := positiongrpc.ToProto(*value)
	if result.Id != 42 || result.Coordinates == nil || result.RecordedAt == nil || !result.RecordedAt.AsTime().IsZero() {
		t.Fatalf("unexpected position: %v", result)
	}
}
