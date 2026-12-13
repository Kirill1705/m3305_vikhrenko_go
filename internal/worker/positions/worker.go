package positions

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

func (pool *Pool) work(ctx context.Context) {
	for {
		item := pool.take(ctx)
		if item == nil {
			return
		}
		pool.process(ctx, item)
	}
}

func (pool *Pool) process(ctx context.Context, item *task) {
	ctx, span := pool.tracer.Start(ctx, "request trip position", trace.WithNewRoot(),
		trace.WithLinks(trace.Link{SpanContext: item.scanSpan}))
	defer span.End()

	defer pool.finish(item)
	pool.active.Add(1)
	defer pool.active.Add(-1)

	started := time.Now()
	err := pool.push.RequestPosition(ctx, item.trip)
	result := resultSuccess
	if err != nil {
		result = resultError
		span.RecordError(err)
		span.SetStatus(codes.Error, "push request failed")
		pool.logger.WarnContext(ctx, "push request failed", "trip_id", item.trip.TripID, "error", err)
	}
	option := metric.WithAttributes(resultAttribute.String(result))
	pool.metrics.requests.Add(ctx, 1, option)
	pool.metrics.duration.Record(ctx, time.Since(started).Seconds(), option)
}
