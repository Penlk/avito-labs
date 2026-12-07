package finish

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	domain "github.com/Penlk/avito-labs/internal/domain/trip"
)

type usecase struct {
	events          events
	stateUpdater    stateUpdater
	tripGetter      tripGetter
	txManager       txManager
	historyAdder    statusHistoryAdder
	pendingRequests pendingRequests
	eventPublisher  eventPublisher
}

func New(
	stateUpdater stateUpdater, tripGetter tripGetter,
	historyAdder statusHistoryAdder, txManager txManager, events events, pendingRequests pendingRequests,
	eventPublisher eventPublisher,
) *usecase {
	return &usecase{
		events:          events,
		stateUpdater:    stateUpdater,
		tripGetter:      tripGetter,
		historyAdder:    historyAdder,
		txManager:       txManager,
		pendingRequests: pendingRequests,
		eventPublisher:  eventPublisher,
	}
}

func (u *usecase) Finish(
	ctx context.Context,
	id uuid.UUID,
) (domain.Trip, error) {
	var result domain.Trip
	err := u.txManager.Do(ctx, func(txCtx context.Context) error {
		trip, err := u.tripGetter.GetById(txCtx, id)
		if err != nil {
			return err
		}
		from := trip.State()
		if err := trip.Finish(time.Now()); err != nil {
			return err
		}

		updated, err := u.stateUpdater.UpdateState(txCtx, trip, from)
		if errors.Is(err, ErrTripNotUpdated) {
			current, readErr := u.tripGetter.GetById(txCtx, id)
			if readErr != nil {
				return fmt.Errorf("check trip after update: %w", readErr)
			}
			if current.State() == (domain.CompletedState{}) {
				return fmt.Errorf("%w: %w", domain.ErrTripCompleted, err)
			}
		}
		if err != nil {
			return err
		}

		to := updated.State().String()
		fromString := from.String()
		err = u.historyAdder.AddStatusHistory(txCtx, updated.Id(), &fromString, to)
		if err != nil {
			return err
		}
		result = updated
		return nil
	})
	if err != nil {
		return domain.Trip{}, fmt.Errorf("finish trip %s: %w", id, err)
	}
	u.pendingRequests.Cancel(id)
	u.events.Completed(ctx, result.Id())

	if err := u.eventPublisher.PublishTripCompleted(ctx, result); err != nil {
		u.events.PublishFailed(ctx, result.Id(), err)
	} else {
		u.events.PublishSucceeded(ctx)
	}
	return result, nil
}
