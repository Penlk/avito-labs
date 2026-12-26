// Package retry provides bounded, context-aware retries independent of transport.
package retry

import (
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"time"
)

type Config struct {
	MaxAttempts int
	Initial     time.Duration
	Max         time.Duration
	Multiplier  float64
	Jitter      float64
}

type Decision struct {
	Retry bool
	// Delay overrides backoff, including jitter and its cap, when provided by the server.
	Delay *time.Duration
}

// Policy is immutable and safe to share between workers. Attempts include the first call.
type Policy struct{ config Config }

func New(config Config) (*Policy, error) {
	if config.MaxAttempts < 1 || config.Initial <= 0 || config.Max < config.Initial ||
		config.Multiplier < 1 || math.IsNaN(config.Multiplier) || math.IsInf(config.Multiplier, 0) ||
		config.Jitter < 0 || config.Jitter > 1 || math.IsNaN(config.Jitter) {
		return nil, errors.New("invalid retry configuration")
	}
	return &Policy{config: config}, nil
}

// Do shares the caller's deadline across all attempts and waits.
func (p *Policy) Do(ctx context.Context, operation func(context.Context) error, classify func(error) Decision) error {
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := operation(ctx)
		if err == nil {
			return nil
		}
		if cause := ctx.Err(); cause != nil {
			return cause
		}
		if attempt+1 >= p.config.MaxAttempts {
			return err
		}
		decision := classify(err)
		if !decision.Retry {
			return err
		}
		delay := p.Delay(attempt)
		if decision.Delay != nil {
			delay = max(0, *decision.Delay)
		}
		if err := wait(ctx, delay); err != nil {
			return err
		}
	}
}

// Delay returns backoff after a failure, starting at attempt zero.
// Persisted retries can keep using this capped delay after MaxAttempts.
func (p *Policy) Delay(attempt int) time.Duration {
	return p.delay(max(0, attempt), rand.Float64()) // #nosec G404 -- jitter is not security-sensitive.
}

func (p *Policy) delay(attempt int, random float64) time.Duration {
	base := min(float64(p.config.Max), float64(p.config.Initial)*math.Pow(p.config.Multiplier, float64(attempt)))
	value := base * (1 - p.config.Jitter + 2*p.config.Jitter*random)
	// Compare before converting to Duration to avoid overflow at the duration limit.
	if value >= float64(p.config.Max) {
		return p.config.Max
	}
	return time.Duration(value)
}

func wait(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return ctx.Err()
	}
}
