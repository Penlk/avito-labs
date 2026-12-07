package create

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/Penlk/avito-labs/internal/domain/trip"
)

type CommandResult struct {
	TripID    uuid.UUID
	Duplicate bool
}

type commandUsecase struct {
	creator  *usecase
	commands processedCommands
}

func NewCommand(creator *usecase, commands processedCommands) *commandUsecase {
	return &commandUsecase{creator: creator, commands: commands}
}

func (u *commandUsecase) Create(ctx context.Context, commandID uuid.UUID, value trip.Trip) (CommandResult, error) {
	if commandID == uuid.Nil {
		return CommandResult{}, trip.ValidationError{Field: "command_id", Reason: "must not be zero"}
	}
	var result CommandResult
	err := u.creator.txManager.Do(ctx, func(txCtx context.Context) error {
		if err := u.commands.Lock(txCtx, commandID); err != nil {
			return err
		}
		tripID, found, err := u.commands.GetTripID(txCtx, commandID)
		if err != nil {
			return err
		}
		if found {
			result = CommandResult{TripID: tripID, Duplicate: true}
			return nil
		}
		created, err := u.creator.create(txCtx, value)
		if err != nil {
			return err
		}
		if err := u.commands.Add(txCtx, commandID, created.Id()); err != nil {
			return err
		}
		result = CommandResult{TripID: created.Id()}
		return nil
	})
	if err != nil {
		return CommandResult{}, fmt.Errorf("create trip for command %s: %w", commandID, err)
	}
	if !result.Duplicate {
		u.creator.events.Created(ctx, result.TripID)
	}
	return result, nil
}
