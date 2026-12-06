package get

import (
	"time"

	"github.com/google/uuid"

	"github.com/Penlk/avito-labs/internal/domain/validation"
	tripv1 "github.com/Penlk/avito-labs/internal/generated/trip/v1"
	"github.com/Penlk/avito-labs/internal/grpc/convert"
)

type query struct {
	tripID uuid.UUID
	from   *time.Time
	to     *time.Time
	limit  int
}

func toQuery(req *tripv1.ListPositionsRequest) (query, error) {
	if req == nil {
		return query{}, validation.Error{Field: "request", Reason: "is required"}
	}
	id, err := convert.ID(req.TripId, "trip_id")
	if err != nil {
		return query{}, err
	}
	result := query{tripID: id, limit: int(req.Limit)}
	if result.limit < 0 {
		return query{}, validation.Error{Field: "limit", Reason: "must not be negative"}
	}
	if req.From != nil {
		from, err := convert.Time(req.From, "from")
		if err != nil {
			return query{}, err
		}
		result.from = &from
	}
	if req.To != nil {
		to, err := convert.Time(req.To, "to")
		if err != nil {
			return query{}, err
		}
		result.to = &to
	}
	if result.from != nil && result.to != nil && result.from.After(*result.to) {
		return query{}, validation.Error{Field: "from", Reason: "must not be after to"}
	}
	return result, nil
}
