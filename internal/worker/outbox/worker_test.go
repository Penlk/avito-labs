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
				tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, fn func(context.Context) error) error {
					if err := fn(txCtx); err != nil {
						return err
					}
					committed = tt.commitErr == nil
					return tt.commitErr
				})
				read := store.EXPECT().Pending(txCtx, 1).Return([]domain.Event{event}, tt.readErr)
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
					observer.EXPECT().Published(gomock.Any(), event, tt.publishErr).Do(func(context.Context, domain.Event, error) {
						if !committed {
							t.Error("reported before commit")
						}
					})
				}
				worker, err := outbox.New(store, tx, publisher, backoff, observer, outbox.Options{PollInterval: time.Second, BatchSize: 1, BatchTimeout: time.Minute}, logger())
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
	tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) })
	event := domain.Event{ID: uuid.New()}
	store.EXPECT().Pending(gomock.Any(), 1).Return([]domain.Event{event}, nil)
	publisher.EXPECT().PublishEvent(gomock.Any(), event).DoAndReturn(func(context.Context, domain.Event) error { cancel(); return context.Canceled })
	worker, err := outbox.New(store, tx, publisher, NewMockbackoff(ctrl), NewMockobserver(ctrl), outbox.Options{PollInterval: time.Second, BatchSize: 1, BatchTimeout: time.Minute}, logger())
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
		tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
			calls++
			err := fn(ctx)
			if calls == 2 {
				cancel()
			}
			return err
		}).Times(2)
		store.EXPECT().Pending(gomock.Any(), 1).Return(nil, nil).Times(2)
		worker, err := outbox.New(store, tx, NewMockpublisher(ctrl), NewMockbackoff(ctrl), NewMockobserver(ctrl), outbox.Options{PollInterval: time.Second, BatchSize: 1, BatchTimeout: time.Minute}, logger())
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
	for _, options := range []outbox.Options{{PollInterval: 0, BatchSize: 1, BatchTimeout: time.Minute}, {PollInterval: time.Second, BatchSize: 0, BatchTimeout: time.Minute}, {PollInterval: time.Second, BatchSize: 1}} {
		if _, err := outbox.New(nil, nil, nil, nil, nil, options, logger()); err == nil {
			t.Fatal("invalid options accepted")
		}
	}
}

func TestPollKeepsProgressWhenBudgetExpires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		store, tx, publisher := NewMockstore(ctrl), NewMocktxManager(ctrl), NewMockpublisher(ctrl)
		observer := NewMockobserver(ctrl)
		events := []domain.Event{{ID: uuid.New()}, {ID: uuid.New()}, {ID: uuid.New()}}
		committed := 0
		staged := false
		tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
			staged = false
			if err := fn(ctx); err != nil {
				return err
			}
			if staged {
				committed++
			}
			return nil
		}).Times(5)
		store.EXPECT().Pending(gomock.Any(), 1).DoAndReturn(func(context.Context, int) ([]domain.Event, error) {
			if committed == len(events) {
				return nil, nil
			}
			return events[committed : committed+1], nil
		}).Times(5)
		calls := map[uuid.UUID]int{}
		publisher.EXPECT().PublishEvent(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, event domain.Event) error {
			calls[event.ID]++
			timer := time.NewTimer(100 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-timer.C:
				return nil
			}
		}).Times(4)
		store.EXPECT().MarkPublished(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, id uuid.UUID) error {
			if id != events[committed].ID {
				t.Error("incorrect event marked published")
			}
			staged = true
			return nil
		}).Times(3)
		observer.EXPECT().Published(gomock.Any(), gomock.Any(), nil).Do(func(_ context.Context, event domain.Event, _ error) {
			if committed == 0 || event.ID != events[committed-1].ID {
				t.Error("reported before event commit")
			}
		}).Times(3)
		worker, err := outbox.New(store, tx, publisher, NewMockbackoff(ctrl), observer, outbox.Options{PollInterval: time.Second, BatchSize: 3, BatchTimeout: 250 * time.Millisecond}, logger())
		if err != nil {
			t.Fatal(err)
		}
		if err := worker.Poll(t.Context()); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("first poll: %v", err)
		}
		if committed != 2 {
			t.Fatalf("lost progress after deadline: committed=%d", committed)
		}
		if err := worker.Poll(t.Context()); err != nil {
			t.Fatal(err)
		}
		if committed != 3 || calls[events[0].ID] != 1 || calls[events[1].ID] != 1 || calls[events[2].ID] != 2 {
			t.Fatalf("remaining event did not advance: committed=%d calls=%v", committed, calls)
		}
	})
}
