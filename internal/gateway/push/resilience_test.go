package push

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestTokenBucket(t *testing.T) {
	start := time.Unix(0, 0)
	bucket := newTokenBucket(10, 4, start)
	var workers sync.WaitGroup
	var allowed atomic.Int32
	for range 100 {
		workers.Go(func() {
			if bucket.allow(start) {
				allowed.Add(1)
			}
		})
	}
	workers.Wait()
	if got := allowed.Load(); got != 4 {
		t.Fatalf("burst allowed %d, want 4", got)
	}

	requests := 0
	for i := 1; i <= 20; i++ {
		now := start.Add(time.Duration(i) * 50 * time.Millisecond)
		if bucket.allow(now) {
			requests++
		}
	}
	if requests != 10 {
		t.Fatalf("allowed %d in one second, want 10", requests)
	}
}

func TestBreaker(t *testing.T) {
	ctx := t.Context()
	start := time.Unix(0, 0)
	metric, err := noop.NewMeterProvider().Meter("test").Int64Counter("transitions")
	if err != nil {
		t.Fatal(err)
	}
	b := newBreaker(BreakerSettings{Failures: 2, OpenFor: time.Second, ProbeSuccesses: 2}, metric)
	permit := func(at time.Time) uint64 {
		t.Helper()
		generation, ok := b.allow(ctx, at)
		if !ok {
			t.Fatalf("unexpected rejection at %s", at.Sub(start))
		}
		return generation
	}
	reject := func(at time.Time) {
		t.Helper()
		if _, ok := b.allow(ctx, at); ok {
			t.Fatalf("unexpected permit at %s", at.Sub(start))
		}
	}
	stale := permit(start)
	b.complete(ctx, start, permit(start), failed)
	b.complete(ctx, start, permit(start), failed)
	b.complete(ctx, start, stale, reached)
	reject(start.Add(time.Millisecond))

	firstProbe := start.Add(time.Second)
	generation := permit(firstProbe)
	reject(firstProbe)
	b.complete(ctx, firstProbe, generation, failed)
	reject(firstProbe)

	secondProbe := start.Add(2 * time.Second)
	b.complete(ctx, secondProbe, permit(secondProbe), reached)
	generation = permit(secondProbe)
	reject(secondProbe)
	b.complete(ctx, secondProbe, generation, reached)
	permit(secondProbe)
	permit(secondProbe)
}

func TestRetryableStatus(t *testing.T) {
	for _, code := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Internal} {
		if !retryable(status.Error(code, "test")) {
			t.Errorf("%s must be retried", code)
		}
	}
	for _, code := range []codes.Code{codes.InvalidArgument, codes.Canceled, codes.NotFound, codes.PermissionDenied} {
		if retryable(status.Error(code, "test")) {
			t.Errorf("%s must finish without retry", code)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if classifyAttempt(ctx, status.Error(codes.DeadlineExceeded, "canceled by caller")) != ignored {
		t.Error("caller cancellation counted as a breaker failure")
	}
	expired, cancelExpired := context.WithDeadline(t.Context(), time.Unix(0, 0))
	defer cancelExpired()
	if classifyAttempt(expired, status.Error(codes.DeadlineExceeded, "budget exceeded")) != failed {
		t.Error("deadline during a network attempt did not count as a breaker failure")
	}
}

func TestRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	const header = "retry-after"
	for _, tc := range []struct {
		value string
		want  time.Duration
	}{
		{"3", 3 * time.Second},
		{"0", 0},
		{now.Add(time.Minute).Format(http.TimeFormat), time.Minute},
	} {
		got := retryAfter(now, nil, metadata.Pairs(header, tc.value))
		if got == nil || *got != tc.want {
			t.Errorf("incorrect delay for %q, want %s", tc.value, tc.want)
		}
	}
	if retryAfter(now, metadata.Pairs(header, "invalid")) != nil {
		t.Fatal("invalid header overrides backoff")
	}
}
