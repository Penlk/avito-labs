package retry

import (
	"context"
	"errors"
	"math"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"go.uber.org/goleak"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func policy(t *testing.T, jitter float64) *Policy {
	t.Helper()
	p, err := New(Config{MaxAttempts: 4, Initial: 100 * time.Millisecond, Max: 250 * time.Millisecond, Multiplier: 2, Jitter: jitter})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestBackoff(t *testing.T) {
	p := policy(t, 0)
	for attempt, want := range []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 250 * time.Millisecond, 250 * time.Millisecond} {
		if got := p.delay(attempt, 0.5); got != want {
			t.Fatalf("attempt %d: got %v, want %v", attempt, got, want)
		}
	}
	p = policy(t, 0.2)
	for random, want := range map[float64]time.Duration{0: 80 * time.Millisecond, 0.5: 100 * time.Millisecond, 1: 120 * time.Millisecond} {
		if got := p.delay(0, random); got != want {
			t.Fatalf("jitter(%v)=%v, want %v", random, got, want)
		}
	}
	for _, random := range []float64{0, 0.1, 0.5, 0.9, 1} {
		if got := p.delay(0, random); got < 80*time.Millisecond || got > 120*time.Millisecond {
			t.Fatalf("jitter outside corridor: %v", got)
		}
		if got := p.delay(10000, random); got > p.config.Max || got < 0 {
			t.Fatalf("backoff exceeded cap or overflowed: %v", got)
		}
	}
}

func TestOperationResultAtCancellation(t *testing.T) {
	for _, failure := range []bool{false, true} {
		t.Run(map[bool]string{false: "confirmed success", true: "failed operation"}[failure], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				calls := 0
				err := policy(t, 0).Do(ctx, func(context.Context) error {
					calls++
					<-ctx.Done()
					if failure {
						return errors.New("operation failed")
					}
					return nil
				}, func(error) Decision {
					t.Error("canceled operation was classified for retry")
					return Decision{Retry: true}
				})
				if calls != 1 || ctx.Err() == nil {
					t.Fatalf("calls=%d context=%v", calls, ctx.Err())
				}
				if failure && !errors.Is(err, context.DeadlineExceeded) || !failure && err != nil {
					t.Fatalf("unexpected result: %v", err)
				}
			})
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err := policy(t, 0).Do(ctx, func(context.Context) error { cancel(); return nil }, func(error) Decision { t.Fatal("success was classified for retry"); return Decision{} })
	if err != nil {
		t.Fatalf("confirmed success became cancellation: %v", err)
	}
}

func TestAttempts(t *testing.T) {
	for _, tt := range []struct {
		name      string
		retry     bool
		successAt int
		calls     int
		elapsed   time.Duration
	}{
		{"exhausted", true, 0, 4, 550 * time.Millisecond},
		{"permanent", false, 0, 1, 0},
		{"success", true, 3, 3, 300 * time.Millisecond},
		{"immediate success", true, 1, 1, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cause := errors.New("test failure")
				calls := 0
				start := time.Now()
				err := policy(t, 0).Do(t.Context(), func(context.Context) error {
					calls++
					if calls == tt.successAt {
						return nil
					}
					return cause
				}, func(error) Decision { return Decision{Retry: tt.retry} })
				if calls != tt.calls || time.Since(start) != tt.elapsed {
					t.Fatalf("calls=%d elapsed=%v", calls, time.Since(start))
				}
				if tt.successAt == 0 && !errors.Is(err, cause) || tt.successAt != 0 && err != nil {
					t.Fatalf("unexpected result: %v", err)
				}
			})
		})
	}
}

func TestCancelAndDeadline(t *testing.T) {
	for _, cancelBefore := range []bool{false, true} {
		t.Run(map[bool]string{true: "before call", false: "during backoff"}[cancelBefore], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if cancelBefore {
					cancel()
				}
				calls := 0
				done := make(chan error, 1)
				go func() {
					done <- policy(t, 0).Do(ctx, func(context.Context) error {
						calls++
						return errors.New("temporary")
					}, func(error) Decision { return Decision{Retry: true} })
				}()
				synctest.Wait()
				cancel()
				if err := <-done; !errors.Is(err, context.Canceled) {
					t.Fatalf("got %v", err)
				}
				if calls != map[bool]int{true: 0, false: 1}[cancelBefore] {
					t.Fatalf("calls=%d", calls)
				}
			})
		})
	}
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		start := time.Now()
		calls := 0
		delay := time.Hour
		err := policy(t, 0).Do(ctx, func(context.Context) error {
			calls++
			return errors.New("temporary")
		}, func(error) Decision { return Decision{Retry: true, Delay: &delay} })
		if !errors.Is(err, context.DeadlineExceeded) || calls != 1 || time.Since(start) != 50*time.Millisecond {
			t.Fatalf("deadline exceeded budget: calls=%d elapsed=%v error=%v", calls, time.Since(start), err)
		}
	})
}

func TestServerDelayOverridesBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		delay := time.Second
		start := time.Now()
		err := policy(t, 0.2).Do(t.Context(), func(context.Context) error {
			calls++
			if calls == 2 {
				return nil
			}
			return errors.New("limited")
		}, func(error) Decision { return Decision{Retry: true, Delay: &delay} })
		if err != nil || time.Since(start) != delay {
			t.Fatalf("elapsed=%v error=%v", time.Since(start), err)
		}
	})
}

func TestSharedPolicy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := policy(t, 0.2)
		var workers sync.WaitGroup
		for range 100 {
			workers.Go(func() {
				calls := 0
				err := p.Do(t.Context(), func(context.Context) error {
					calls++
					if calls == 2 {
						return nil
					}
					return errors.New("temporary")
				}, func(error) Decision { return Decision{Retry: true} })
				if err != nil || calls != 2 {
					t.Errorf("calls=%d err=%v", calls, err)
				}
			})
		}
		workers.Wait()
	})
}

func TestInvalidConfig(t *testing.T) {
	valid := policy(t, 0.2).config
	for _, change := range []func(*Config){
		func(c *Config) { c.MaxAttempts = 0 }, func(c *Config) { c.Initial = 0 },
		func(c *Config) { c.Max = c.Initial - 1 }, func(c *Config) { c.Multiplier = 0.5 },
		func(c *Config) { c.Multiplier = math.NaN() }, func(c *Config) { c.Multiplier = math.Inf(1) },
		func(c *Config) { c.Jitter = -0.1 }, func(c *Config) { c.Jitter = 1.1 },
		func(c *Config) { c.Jitter = math.NaN() },
	} {
		config := valid
		change(&config)
		if _, err := New(config); err == nil {
			t.Fatalf("accepted invalid config: %+v", config)
		}
	}
}
