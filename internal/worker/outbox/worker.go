package outbox

import (
	"context"
	"errors"
	"log/slog"
	"time"

	domain "github.com/Penlk/avito-labs/internal/domain/outbox"
)

type Options struct {
	PollInterval time.Duration
	BatchSize    int
	BatchTimeout time.Duration
}

type Worker struct {
	store     store
	tx        txManager
	publisher publisher
	backoff   backoff
	observer  observer
	options   Options
	logger    *slog.Logger
}

func New(store store, tx txManager, publisher publisher, backoff backoff, observer observer, options Options, logger *slog.Logger) (*Worker, error) {
	if options.PollInterval <= 0 || options.BatchSize <= 0 || options.BatchTimeout <= 0 {
		return nil, errors.New("outbox poll interval, batch size and timeout must be positive")
	}
	return &Worker{store: store, tx: tx, publisher: publisher, backoff: backoff, observer: observer, options: options, logger: logger}, nil
}

func (w *Worker) Run(ctx context.Context) {
	ticker := time.NewTicker(w.options.PollInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		if err := w.Poll(ctx); err != nil && ctx.Err() == nil {
			w.logger.WarnContext(ctx, "outbox poll failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// Poll processes at most BatchSize events within one polling budget.
// Each event commits independently so a late cancellation preserves earlier progress.
func (w *Worker) Poll(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, w.options.BatchTimeout)
	defer cancel()
	for range w.options.BatchSize {
		found, err := w.publishNext(ctx)
		if err != nil {
			return err
		}
		if !found {
			return nil
		}
	}
	return nil
}

func (w *Worker) publishNext(ctx context.Context) (bool, error) {
	var event *domain.Event
	var publishErr error
	err := w.tx.Do(ctx, func(txCtx context.Context) error {
		events, err := w.store.Pending(txCtx, 1)
		if err != nil {
			return err
		}
		if len(events) == 0 {
			return nil
		}
		event = &events[0]
		if err := txCtx.Err(); err != nil {
			return err
		}
		publishErr = w.publisher.PublishEvent(txCtx, *event)
		if err := txCtx.Err(); err != nil {
			return err
		}
		if publishErr != nil {
			next := time.Now().Add(w.backoff.Delay(event.Attempts))
			return w.store.MarkFailed(txCtx, event.ID, publishErr, next)
		}
		return w.store.MarkPublished(txCtx, event.ID)
	})
	if err != nil {
		return false, err
	}
	if event == nil {
		return false, nil
	}
	w.observer.Published(ctx, *event, publishErr)
	return true, nil
}
