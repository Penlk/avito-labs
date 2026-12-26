//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package tripcommands

import (
	"context"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Penlk/avito-labs/internal/domain/trip"
	"github.com/Penlk/avito-labs/internal/usecase/trip/create"
)

type tripCreator interface {
	Create(ctx context.Context, commandID uuid.UUID, value trip.Trip) (create.CommandResult, error)
}

type recordConsumer interface {
	Poll(ctx context.Context) kgo.Fetches
	Commit(ctx context.Context, records ...*kgo.Record) error
	Rewind(fetches kgo.Fetches)
	AllowRebalance()
}

type recordHandler interface {
	Handle(ctx context.Context, record *kgo.Record) error
}

type deadLetterPublisher interface {
	Publish(ctx context.Context, record *kgo.Record, reason string, cause error) error
}

type commandObserver interface {
	Consumed(ctx context.Context, result string)
}
