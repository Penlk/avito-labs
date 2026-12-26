// Package ratelimit implements a shared token bucket for outgoing calls.
package ratelimit

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"
)

type Limiter struct {
	mu      sync.Mutex
	rps     float64
	burst   float64
	tokens  float64
	updated time.Time
}

func New(rps, burst int) (*Limiter, error) {
	if rps <= 0 || burst <= 0 {
		return nil, errors.New("rate limit RPS and burst must be positive")
	}
	return &Limiter{
		rps: float64(rps), burst: float64(burst), tokens: float64(burst), updated: time.Now(),
	}, nil
}

// Wait takes one token, waiting within the caller's deadline if necessary.
func (l *Limiter) Wait(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		delay := l.take()
		if delay == 0 {
			return nil
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
			// Another worker may have taken the token. Check under the lock again.
		}
	}
}

func (l *Limiter) take() time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()

	now := time.Now()
	l.tokens = min(l.burst, l.tokens+now.Sub(l.updated).Seconds()*l.rps)
	l.updated = now
	if l.tokens >= 1 {
		l.tokens--
		return 0
	}
	// Round up so even a fractional nanosecond causes a wait instead of a busy loop.
	return time.Duration(math.Ceil((1 - l.tokens) / l.rps * float64(time.Second)))
}
