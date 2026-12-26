package outbox_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"

	domain "github.com/Penlk/avito-labs/internal/domain/outbox"
	"github.com/Penlk/avito-labs/internal/worker/outbox"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }
func logger() *slog.Logger  { return slog.New(slog.NewJSONHandler(io.Discard, nil)) }

func TestPoll(t *testing.T) {
	cause := errors.New("failure")
	for _, tt := range []struct {
		name                                    string
		readErr, publishErr, saveErr, commitErr error
	}{
		{name: "success"},
		{name: "broker unavailable", publishErr: cause},
		{name: "select failure", readErr: cause},
		{name: "mark failure", saveErr: cause},
		{name: "save retry failure", publishErr: cause, saveErr: cause},
		{name: "commit failure", commitErr: cause},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctrl := gomock.NewController(t)
				store, tx, publisher := NewMockstore(ctrl), NewMocktxManager(ctrl), NewMockpublisher(ctrl)
				backoff, observer := NewMockbackoff(ctrl), NewMockobserver(ctrl)
				event := domain.Event{ID: uuid.New(), Attempts: 2}
				ctx := t.Context()
				txCtx, cancel := context.WithCancel(ctx)
				defer cancel()
				committed := false
				tx.EXPECT().Do(ctx, gomock.Any()).DoAndReturn(func(_ context.Context, fn func(context.Context) error) error {
					if err := fn(txCtx); err != nil {
						return err
					}
					committed = tt.commitErr == nil
					return tt.commitErr
				})
				read := store.EXPECT().Pending(txCtx, 10).Return([]domain.Event{event}, tt.readErr)
				if tt.readErr == nil {
					sent := publisher.EXPECT().PublishEvent(txCtx, event).Return(tt.publishErr).After(read)
					if tt.publishErr != nil {
						delay := backoff.EXPECT().Delay(2).Return(time.Second).After(sent)
						store.EXPECT().MarkFailed(txCtx, event.ID, tt.publishErr, time.Now().Add(time.Second)).Return(tt.saveErr).After(delay)
					} else {
						store.EXPECT().MarkPublished(txCtx, event.ID).Return(tt.saveErr).After(sent)
					}
				}
				want := errors.Join(tt.readErr, tt.saveErr, tt.commitErr)
				if want == nil {
					observer.EXPECT().Published(ctx, event, tt.publishErr).Do(func(context.Context, domain.Event, error) {
						if !committed {
							t.Error("reported before commit")
						}
					})
				}
				worker, err := outbox.New(store, tx, publisher, backoff, observer, outbox.Options{PollInterval: time.Second, BatchSize: 10}, logger())
				if err != nil {
					t.Fatal(err)
				}
				err = worker.Poll(ctx)
				if want == nil && err != nil || want != nil && !errors.Is(err, cause) {
					t.Fatalf("got %v want %v", err, want)
				}
			})
		})
	}
}

func TestPollCancellation(t *testing.T) {
	ctrl := gomock.NewController(t)
	store, tx, publisher := NewMockstore(ctrl), NewMocktxManager(ctrl), NewMockpublisher(ctrl)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	tx.EXPECT().Do(ctx, gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) })
	event := domain.Event{ID: uuid.New()}
	store.EXPECT().Pending(ctx, 1).Return([]domain.Event{event}, nil)
	publisher.EXPECT().PublishEvent(ctx, event).DoAndReturn(func(context.Context, domain.Event) error { cancel(); return context.Canceled })
	worker, err := outbox.New(store, tx, publisher, NewMockbackoff(ctrl), NewMockobserver(ctrl), outbox.Options{PollInterval: time.Second, BatchSize: 1}, logger())
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.Poll(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestRunPollsAndStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		store, tx := NewMockstore(ctrl), NewMocktxManager(ctrl)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		calls := 0
		tx.EXPECT().Do(ctx, gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
			calls++
			err := fn(ctx)
			if calls == 2 {
				cancel()
			}
			return err
		}).Times(2)
		store.EXPECT().Pending(ctx, 1).Return(nil, nil).Times(2)
		worker, err := outbox.New(store, tx, NewMockpublisher(ctrl), NewMockbackoff(ctrl), NewMockobserver(ctrl), outbox.Options{PollInterval: time.Second, BatchSize: 1}, logger())
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		worker.Run(ctx)
		if calls != 2 || time.Since(start) != time.Second {
			t.Fatalf("calls=%d elapsed=%v", calls, time.Since(start))
		}
	})
}

func TestInvalidOptions(t *testing.T) {
	for _, options := range []outbox.Options{{PollInterval: 0, BatchSize: 1}, {PollInterval: time.Second, BatchSize: 0}} {
		if _, err := outbox.New(nil, nil, nil, nil, nil, options, logger()); err == nil {
			t.Fatal("invalid options accepted")
		}
	}
}
