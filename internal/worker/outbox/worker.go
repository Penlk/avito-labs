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
	if options.PollInterval <= 0 || options.BatchSize <= 0 {
		return nil, errors.New("outbox poll interval and batch size must be positive")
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

func (w *Worker) Poll(ctx context.Context) error {
	type outcome struct {
		event domain.Event
		err   error
	}
	var outcomes []outcome
	err := w.tx.Do(ctx, func(txCtx context.Context) error {
		events, err := w.store.Pending(txCtx, w.options.BatchSize)
		if err != nil {
			return err
		}
		outcomes = make([]outcome, 0, len(events))
		for _, event := range events {
			if err := txCtx.Err(); err != nil {
				return err
			}
			publishErr := w.publisher.PublishEvent(txCtx, event)
			if err := txCtx.Err(); err != nil {
				return err
			}
			if publishErr != nil {
				next := time.Now().Add(w.backoff.Delay(event.Attempts))
				err = w.store.MarkFailed(txCtx, event.ID, publishErr, next)
			} else {
				err = w.store.MarkPublished(txCtx, event.ID)
			}
			if err != nil {
				return err
			}
			outcomes = append(outcomes, outcome{event: event, err: publishErr})
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, result := range outcomes {
		w.observer.Published(ctx, result.event, result.err)
	}
	return nil
}
