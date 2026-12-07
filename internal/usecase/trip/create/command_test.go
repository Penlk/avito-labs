package create_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/Penlk/avito-labs/internal/domain/trip"
	"github.com/Penlk/avito-labs/internal/domain/trip/vo"
	"github.com/Penlk/avito-labs/internal/usecase/trip/create"
)

func TestCreateCommand(t *testing.T) {
	failed := errors.New("storage failed")
	for _, test := range []struct {
		name                                                                 string
		duplicate                                                            bool
		lockErr, lookupErr, createErr, historyErr, inboxErr, commitErr, want error
	}{
		{name: "success"},
		{name: "duplicate", duplicate: true},
		{name: "lock", lockErr: failed, want: failed},
		{name: "lookup", lookupErr: failed, want: failed},
		{name: "create", createErr: trip.ErrDriverBusy, want: trip.ErrDriverBusy},
		{name: "history", historyErr: failed, want: failed},
		{name: "inbox", inboxErr: failed, want: failed},
		{name: "commit", commitErr: failed, want: failed},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			repo, history := NewMocktripCreator(ctrl), NewMockstatusHistoryAdder(ctrl)
			tx, events, commands := NewMocktxManager(ctrl), NewMockevents(ctrl), NewMockprocessedCommands(ctrl)
			value, err := trip.NewTrip(uuid.New(), uuid.New(), vo.Coordinates{}, vo.Price{}, vo.Coordinates{})
			if err != nil {
				t.Fatal(err)
			}
			commandID, existingTripID := uuid.New(), uuid.New()
			ctx := t.Context()
			txCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			committed := false
			tx.EXPECT().Do(ctx, gomock.Any()).DoAndReturn(func(_ context.Context, fn func(context.Context) error) error {
				if err := fn(txCtx); err != nil {
					return err
				}
				committed = test.commitErr == nil
				return test.commitErr
			})
			lock := commands.EXPECT().Lock(txCtx, commandID).Return(test.lockErr)
			if test.lockErr == nil {
				lookup := commands.EXPECT().GetTripID(txCtx, commandID).
					Return(existingTripID, test.duplicate, test.lookupErr).After(lock)
				if test.lookupErr == nil && !test.duplicate {
					insert := repo.EXPECT().Create(txCtx, *value).Return(*value, test.createErr).After(lookup)
					if test.createErr == nil {
						historyCall := history.EXPECT().AddStatusHistory(txCtx, value.Id(), nil, "active").
							Return(test.historyErr).After(insert)
						if test.historyErr == nil {
							commands.EXPECT().Add(txCtx, commandID, value.Id()).Return(test.inboxErr).After(historyCall)
						}
					}
				}
			}
			if test.want == nil && !test.duplicate {
				events.EXPECT().Created(ctx, value.Id()).Do(func(context.Context, uuid.UUID) {
					if !committed {
						t.Error("creation was reported before the transaction commit")
					}
				})
			}
			creator := create.New(repo, history, tx, events)
			got, err := create.NewCommand(creator, commands).Create(ctx, commandID, *value)
			if !errors.Is(err, test.want) {
				t.Fatalf("error=%v want=%v", err, test.want)
			}
			if test.want != nil {
				if got != (create.CommandResult{}) {
					t.Fatalf("returned result after rollback: %+v", got)
				}
				return
			}
			wantID := value.Id()
			if test.duplicate {
				wantID = existingTripID
			}
			if got.TripID != wantID || got.Duplicate != test.duplicate {
				t.Fatalf("result=%+v want ID=%s duplicate=%t", got, wantID, test.duplicate)
			}
		})
	}
}

func TestCreateCommandRejectsZeroID(t *testing.T) {
	ctrl := gomock.NewController(t)
	creator := create.New(NewMocktripCreator(ctrl), NewMockstatusHistoryAdder(ctrl), NewMocktxManager(ctrl), NewMockevents(ctrl))
	_, err := create.NewCommand(creator, NewMockprocessedCommands(ctrl)).Create(t.Context(), uuid.Nil, trip.Trip{})
	var validation trip.ValidationError
	if !errors.As(err, &validation) || validation.Field != "command_id" {
		t.Fatalf("expected command_id validation, got %v", err)
	}
}
