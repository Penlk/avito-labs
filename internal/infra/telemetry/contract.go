//go:generate go tool mockgen -source contract.go -destination mocks_test.go -package telemetry_test
package telemetry

import "context"

type activeTripsCounter interface {
	CountActive(ctx context.Context) (int64, error)
}

type consumerLagReader interface {
	Lag(ctx context.Context) (int64, error)
}

type outboxStats interface {
	Stats(context.Context) (int64, float64, error)
}
