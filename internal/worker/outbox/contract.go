//go:generate go tool mockgen -source contract.go -destination mocks_test.go -package outbox_test
package outbox

import (
	"context"
	"time"

	"github.com/google/uuid"

	domain "github.com/Penlk/avito-labs/internal/domain/outbox"
)

type store interface {
	Pending(context.Context, int) ([]domain.Event, error)
	MarkPublished(context.Context, uuid.UUID) error
	MarkFailed(context.Context, uuid.UUID, error, time.Time) error
}
type txManager interface {
	Do(context.Context, func(context.Context) error) error
}
type publisher interface {
	PublishEvent(context.Context, domain.Event) error
}
type (
	backoff  interface{ Delay(int) time.Duration }
	observer interface {
		Published(context.Context, domain.Event, error)
	}
)
