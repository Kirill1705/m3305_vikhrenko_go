package retry

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type Backoff struct {
	MaxAttempts int
	Initial     time.Duration
	Max         time.Duration
	Multiplier  float64
	Jitter      float64
}

func (b Backoff) Delay(attempt int) time.Duration {
	return b.delay(attempt, rand.Float64()) //nolint:gosec // Backoff jitter does not require cryptographic randomness.
}

func (b Backoff) delay(attempt int, sample float64) time.Duration {
	maximum := float64(b.Max)
	base := min(maximum, float64(b.Initial)*math.Pow(b.Multiplier, float64(attempt)))
	delay := base * (1 + b.Jitter*(2*sample-1))
	if delay >= maximum {
		return b.Max
	}
	return time.Duration(delay)
}

type Decision struct {
	Retry bool
	After *time.Duration
}

type Policy struct {
	backoff   Backoff
	counter   metric.Int64Counter
	operation attribute.KeyValue
	logger    *slog.Logger
}

func New(backoff Backoff, meter metric.Meter, logger *slog.Logger, operation string) (Policy, error) {
	counter, err := meter.Int64Counter("tripgo.retry.attempts")
	if err != nil {
		return Policy{}, fmt.Errorf("create retry counter: %w", err)
	}
	return Policy{backoff: backoff, counter: counter, operation: attribute.String("operation", operation), logger: logger}, nil
}

func (p Policy) Do(ctx context.Context, call func() error, decide func(error) Decision) error {
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			if attempt > 0 {
				p.record(ctx, "exhausted")
			}
			return err
		}
		if attempt > 0 {
			p.record(ctx, "retry")
		}
		err := call()
		if err == nil {
			if attempt > 0 {
				p.record(ctx, "success")
			}
			return nil
		}
		decision := decide(err)
		if !decision.Retry {
			return err
		}
		if attempt+1 >= p.backoff.MaxAttempts {
			p.record(ctx, "exhausted")
			return err
		}
		delay := p.backoff.Delay(attempt)
		if decision.After != nil {
			delay = *decision.After
		}
		p.logger.WarnContext(ctx, "retrying outgoing call", "operation", p.operation.Value.AsString(),
			"attempt", attempt+2, "delay", delay, "error", err)
		if err := wait(ctx, delay); err != nil {
			p.record(ctx, "exhausted")
			return err
		}
	}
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

func (p Policy) record(ctx context.Context, outcome string) {
	p.counter.Add(ctx, 1, metric.WithAttributes(p.operation, attribute.String("outcome", outcome)))
}
