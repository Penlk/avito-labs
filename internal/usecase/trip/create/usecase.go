package create

import (
	"context"
	"fmt"

	domain "github.com/Penlk/avito-labs/internal/domain/trip"
)

type usecase struct {
	events       events
	tripCreator  tripCreator
	historyAdder statusHistoryAdder
	txManager    txManager
}

func (u *usecase) Create(ctx context.Context, trip domain.Trip) (domain.Trip, error) {
	var result domain.Trip
	err := u.txManager.Do(ctx, func(txCtx context.Context) error {
		var err error
		result, err = u.create(txCtx, trip)
		return err
	})
	if err != nil {
		return domain.Trip{}, fmt.Errorf("create trip: %w", err)
	}
	u.events.Created(ctx, result.Id())
	return result, nil
}

func (u *usecase) create(ctx context.Context, trip domain.Trip) (domain.Trip, error) {
	created, err := u.tripCreator.Create(ctx, trip)
	if err != nil {
		return domain.Trip{}, err
	}
	if err := u.historyAdder.AddStatusHistory(ctx, created.Id(), nil, trip.State().String()); err != nil {
		return domain.Trip{}, err
	}
	return created, nil
}

func New(tripCreator tripCreator, historyAdder statusHistoryAdder, txManager txManager, events events) *usecase {
	return &usecase{
		events:       events,
		tripCreator:  tripCreator,
		historyAdder: historyAdder,
		txManager:    txManager,
	}
}
