package retry

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel/metric/noop"
)

func TestBackoff(t *testing.T) {
	backoff := Backoff{Initial: 100 * time.Millisecond, Max: 500 * time.Millisecond, Multiplier: 2, Jitter: .2}
	for attempt, want := range []time.Duration{100, 200, 400, 500, 500} {
		if got := backoff.delay(attempt, .5); got != want*time.Millisecond {
			t.Fatalf("attempt %d: got %s, want %dms", attempt, got, want)
		}
	}
	for i := range 100 {
		sample := float64(i) / 100
		if got := backoff.delay(1, sample); got < 160*time.Millisecond || got > 240*time.Millisecond {
			t.Fatalf("jitter outside allowed range: %s", got)
		}
		if got := backoff.delay(20, sample); got < 400*time.Millisecond || got > backoff.Max {
			t.Fatalf("jitter outside capped range: %s", got)
		}
	}
}

func TestPolicy(t *testing.T) {
	failure := errors.New("outgoing call failed")
	after := 200 * time.Millisecond
	for _, tc := range []struct {
		name       string
		retry      bool
		maxTime    time.Duration
		retryAfter *time.Duration
		calls      int
		elapsed    time.Duration
		want       error
	}{
		{name: "permanent", maxTime: time.Second, calls: 1, want: failure},
		{name: "exhausted", retry: true, maxTime: time.Second, calls: 3, elapsed: 300 * time.Millisecond, want: failure},
		{name: "timeout during backoff", retry: true, maxTime: 50 * time.Millisecond, calls: 1, elapsed: 50 * time.Millisecond, want: context.DeadlineExceeded},
		{name: "server delay", retry: true, maxTime: time.Second, retryAfter: &after, calls: 3, elapsed: 400 * time.Millisecond, want: failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), tc.maxTime)
				defer cancel()
				calls := 0
				start := time.Now()
				err := testPolicy(t).Do(ctx, func() error { calls++; return failure }, func(error) Decision {
					return Decision{Retry: tc.retry, After: tc.retryAfter}
				})
				if !errors.Is(err, tc.want) || calls != tc.calls || time.Since(start) != tc.elapsed {
					t.Fatalf("got error %v, %d calls in %s, want %v, %d calls in %s", err, calls, time.Since(start), tc.want, tc.calls, tc.elapsed)
				}
			})
		})
	}
}

func TestCancellationDuringBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		policy := testPolicy(t)
		start := time.Now()
		go func() {
			done <- policy.Do(ctx, func() error { return errors.New("temporary") }, func(error) Decision {
				return Decision{Retry: true}
			})
		}()
		synctest.Wait()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) || time.Since(start) != 0 {
			t.Fatalf("got %v after %s", err, time.Since(start))
		}
	})
}

func testPolicy(t *testing.T) Policy {
	t.Helper()
	policy, err := New(Backoff{
		MaxAttempts: 3, Initial: 100 * time.Millisecond, Max: time.Second, Multiplier: 2,
	}, noop.NewMeterProvider().Meter("test"), slog.New(slog.DiscardHandler), "test")
	if err != nil {
		t.Fatal(err)
	}
	return policy
}
