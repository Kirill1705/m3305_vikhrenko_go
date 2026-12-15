package push

import (
	"context"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type BreakerSettings struct {
	Failures       int
	OpenFor        time.Duration
	ProbeSuccesses int
}

type breakerState string

const (
	closed   breakerState = "closed"
	open     breakerState = "open"
	halfOpen breakerState = "half-open"
)

type attemptResult int

const (
	ignored attemptResult = iota
	reached
	failed
)

type breaker struct {
	mu          sync.Mutex
	settings    BreakerSettings
	transitions metric.Int64Counter
	state       breakerState
	generation  uint64
	failures    int
	successes   int
	probing     bool
	openUntil   time.Time
}

func newBreaker(settings BreakerSettings, transitions metric.Int64Counter) *breaker {
	return &breaker{settings: settings, transitions: transitions, state: closed}
}

func (b *breaker) allow(ctx context.Context, now time.Time) (uint64, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.state == open {
		if now.Before(b.openUntil) {
			return 0, false
		}
		b.transition(ctx, halfOpen)
	}
	if b.state == halfOpen {
		if b.probing {
			return 0, false
		}
		b.probing = true
	}
	return b.generation, true
}

func (b *breaker) complete(ctx context.Context, now time.Time, generation uint64, result attemptResult) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if generation != b.generation {
		return
	}
	if b.state == halfOpen {
		b.probing = false
		if result == reached {
			b.successes++
			if b.successes == b.settings.ProbeSuccesses {
				b.transition(ctx, closed)
			}
		}
		if result == failed {
			b.trip(ctx, now)
		}
		return
	}

	switch result {
	case reached:
		b.failures = 0
	case failed:
		b.failures++
		if b.failures == b.settings.Failures {
			b.trip(ctx, now)
		}
	}
}

func (b *breaker) trip(ctx context.Context, now time.Time) {
	b.openUntil = now.Add(b.settings.OpenFor)
	b.transition(ctx, open)
}

func (b *breaker) transition(ctx context.Context, state breakerState) {
	b.state = state
	b.generation++
	b.failures = 0
	b.successes = 0
	b.probing = false
	b.transitions.Add(ctx, 1, metric.WithAttributes(attribute.String("state", string(state))))
}
