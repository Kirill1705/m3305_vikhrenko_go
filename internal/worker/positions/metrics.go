package positions

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const resultAttribute = attribute.Key("result")

type metrics struct {
	checks   metric.Int64Counter
	requests metric.Int64Counter
	duration metric.Float64Histogram
	rowsRead metric.Int64Histogram
}

func newMetrics(meter metric.Meter, pool *Pool) (metrics, error) {
	checks, err := meter.Int64Counter("tripgo.stale_checks")
	if err != nil {
		return metrics{}, fmt.Errorf("create stale check counter: %w", err)
	}
	requests, err := meter.Int64Counter("tripgo.position_requests")
	if err != nil {
		return metrics{}, fmt.Errorf("create position request counter: %w", err)
	}
	duration, err := meter.Float64Histogram("tripgo.position_requests.duration", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(.005, .01, .025, .05, .1, .25, .5, .8, 1, 2.5, 5, 10))
	if err != nil {
		return metrics{}, fmt.Errorf("create position request duration: %w", err)
	}
	rowsRead, err := meter.Int64Histogram("tripgo.stale_checks.rows_read", metric.WithUnit("{row}"),
		metric.WithExplicitBucketBoundaries(0, 25, 50, 100, 250, 500, 1000))
	if err != nil {
		return metrics{}, fmt.Errorf("create scanned rows histogram: %w", err)
	}
	queue, err := meter.Int64ObservableGauge("tripgo.position_requests.queue.size")
	if err != nil {
		return metrics{}, fmt.Errorf("create queue size gauge: %w", err)
	}
	active, err := meter.Int64ObservableGauge("tripgo.position_requests.workers.active")
	if err != nil {
		return metrics{}, fmt.Errorf("create active workers gauge: %w", err)
	}
	_, err = meter.RegisterCallback(func(_ context.Context, observer metric.Observer) error {
		observer.ObserveInt64(queue, int64(pool.queueSize()))
		observer.ObserveInt64(active, pool.active.Load())
		return nil
	}, queue, active)
	if err != nil {
		return metrics{}, fmt.Errorf("register position pool gauges: %w", err)
	}
	return metrics{checks: checks, requests: requests, duration: duration, rowsRead: rowsRead}, nil
}
