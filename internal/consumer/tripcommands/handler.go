package tripcommands

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
)

type Handler struct {
	usecase  tripCreator
	observer commandObserver
}

func New(usecase tripCreator, observer commandObserver) *Handler {
	return &Handler{usecase: usecase, observer: observer}
}

func (h *Handler) Handle(ctx context.Context, record *kgo.Record) error {
	if record == nil {
		return fmt.Errorf("%w: missing record", ErrInvalidCommand)
	}
	var body createTripCommand
	if err := json.Unmarshal(record.Value, &body); err != nil {
		return fmt.Errorf("%w: decode JSON: %w", ErrInvalidCommand, err)
	}
	value, err := toDomain(body)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidCommand, err)
	}
	result, err := h.usecase.Create(ctx, body.CommandID, *value)
	if err != nil {
		return fmt.Errorf("create trip for command %s: %w", body.CommandID, err)
	}
	if h.observer != nil {
		outcome := "ok"
		if result.Duplicate {
			outcome = "duplicate"
		}
		h.observer.Consumed(ctx, outcome)
	}
	return nil
}
