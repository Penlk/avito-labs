package ratelimit_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"go.uber.org/goleak"

	"github.com/Penlk/avito-labs/internal/infra/ratelimit"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func newLimiter(t *testing.T, burst int) *ratelimit.Limiter {
	t.Helper()
	limiter, err := ratelimit.New(10, burst)
	if err != nil {
		t.Fatal(err)
	}
	return limiter
}

func takeToken(t *testing.T, limiter *ratelimit.Limiter) {
	t.Helper()
	if err := limiter.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestBurstAndRefillCap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limiter := newLimiter(t, 3)
		for round := range 2 {
			if round > 0 {
				// Simulate an idle hour. Accumulation must still stop at burst.
				<-time.After(time.Hour)
			}
			start := time.Now()
			for range 3 {
				takeToken(t, limiter)
			}
			if elapsed := time.Since(start); elapsed != 0 {
				t.Fatalf("initial burst took %v", elapsed)
			}
			takeToken(t, limiter)
			if elapsed := time.Since(start); elapsed != 100*time.Millisecond {
				t.Fatalf("next token took %v", elapsed)
			}
		}
	})
}

func TestTenRequestsPerSecond(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limiter := newLimiter(t, 1)
		takeToken(t, limiter) // Consume the initial burst.
		start := time.Now()
		for range 10 {
			takeToken(t, limiter)
		}
		if elapsed := time.Since(start); elapsed != time.Second {
			t.Fatalf("ten replenished tokens took %v", elapsed)
		}
	})
}

func TestPartialTokenAccumulates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limiter := newLimiter(t, 1)
		takeToken(t, limiter)
		start := time.Now()
		<-time.After(50 * time.Millisecond)
		takeToken(t, limiter)
		if elapsed := time.Since(start); elapsed != 100*time.Millisecond {
			t.Fatalf("partial token was lost: %v", elapsed)
		}
	})
}

func TestCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limiter := newLimiter(t, 1)
		takeToken(t, limiter)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		start := time.Now()
		go func() { done <- limiter.Wait(ctx) }()
		synctest.Wait()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v", err)
		}
		if time.Since(start) != 0 {
			t.Fatal("cancellation waited for a token")
		}
		// A canceled waiter does not reserve a future token.
		takeToken(t, limiter)
		if time.Since(start) != 100*time.Millisecond {
			t.Fatal("canceled waiter consumed a future token")
		}
	})
}

func TestDeadlineAndAlreadyCanceled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limiter := newLimiter(t, 1)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := limiter.Wait(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled context got %v", err)
		}
		// An already canceled call must not consume the initial token.
		start := time.Now()
		takeToken(t, limiter)
		if time.Since(start) != 0 {
			t.Fatal("initial token was consumed by canceled call")
		}
		ctx, cancel = context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		if err := limiter.Wait(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("deadline got %v", err)
		}
		if time.Since(start) != 50*time.Millisecond {
			t.Fatal("wait exceeded deadline")
		}
	})
}

func TestConcurrentWorkersShareTokens(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const workers = 20
		limiter := newLimiter(t, 2)
		start := time.Now()
		results := make(chan time.Duration, workers)
		var group sync.WaitGroup
		for range workers {
			group.Go(func() {
				if err := limiter.Wait(t.Context()); err != nil {
					t.Error(err)
					return
				}
				results <- time.Since(start)
			})
		}
		group.Wait()
		close(results)
		times := make([]time.Duration, 0, workers)
		for elapsed := range results {
			times = append(times, elapsed)
		}
		slices.Sort(times)
		if len(times) != workers {
			t.Fatalf("only %d workers finished", len(times))
		}
		for i, elapsed := range times {
			want := time.Duration(max(0, i-1)) * 100 * time.Millisecond
			if elapsed != want {
				t.Fatalf("token %d at %v, want %v", i, elapsed, want)
			}
		}
	})
}

func TestInvalidConfig(t *testing.T) {
	for _, pair := range [][2]int{{0, 1}, {-1, 1}, {1, 0}, {1, -1}} {
		if _, err := ratelimit.New(pair[0], pair[1]); err == nil {
			t.Fatalf("accepted invalid rate limit: %v", pair)
		}
	}
}
