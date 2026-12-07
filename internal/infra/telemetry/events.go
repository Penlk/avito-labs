package telemetry

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type Events struct {
	logger    *slog.Logger
	created   metric.Int64Counter
	completed metric.Int64Counter
	published metric.Int64Counter
	saved     metric.Int64Counter
}

func NewEvents(meter metric.Meter, logger *slog.Logger) (*Events, error) {
	created, err := meter.Int64Counter("tripgo.trips.created")
	if err != nil {
		return nil, fmt.Errorf("created counter: %w", err)
	}
	completed, err := meter.Int64Counter("tripgo.trips.completed")
	if err != nil {
		return nil, fmt.Errorf("completed counter: %w", err)
	}
	published, err := meter.Int64Counter("tripgo.events.published")
	if err != nil {
		return nil, fmt.Errorf("published events counter: %w", err)
	}
	saved, err := meter.Int64Counter("tripgo.positions.saved")
	if err != nil {
		return nil, fmt.Errorf("saved positions counter: %w", err)
	}
	return &Events{logger: logger, created: created, completed: completed, published: published, saved: saved}, nil
}

func (e *Events) Created(ctx context.Context, id uuid.UUID) {
	e.created.Add(ctx, 1)
	e.logger.InfoContext(ctx, "trip created", "trip_id", id.String())
}

func (e *Events) Completed(ctx context.Context, id uuid.UUID) {
	e.completed.Add(ctx, 1)
	e.logger.InfoContext(ctx, "trip completed", "trip_id", id.String())
}

func (e *Events) PublishFailed(ctx context.Context, id uuid.UUID, err error) {
	e.published.Add(ctx, 1, metric.WithAttributes(
		attribute.String("event_type", "trip.completed"), attribute.String("result", "error"),
	))
	e.logger.ErrorContext(ctx, "trip completed event publication failed", "trip_id", id.String(), "error", err)
}

func (e *Events) PublishSucceeded(ctx context.Context) {
	e.published.Add(ctx, 1, metric.WithAttributes(
		attribute.String("event_type", "trip.completed"), attribute.String("result", "ok"),
	))
}

func (e *Events) PositionSaved(ctx context.Context) { e.saved.Add(ctx, 1) }
