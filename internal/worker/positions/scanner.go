package positions

import (
	"context"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
)

func (pool *Pool) scan(ctx context.Context) {
	ticks := pool.newTicker(pool.cfg.CheckInterval)
	defer ticks.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticks.Ticks():
			if ctx.Err() != nil {
				return
			}
			pool.scanOnce(ctx)
		}
	}
}

func (pool *Pool) scanOnce(ctx context.Context) {
	ctx, span := pool.tracer.Start(ctx, "scan stale trips")
	defer span.End()

	pool.mu.Lock()
	pool.cancelledDuringScan = make(map[uuid.UUID]struct{})
	pool.mu.Unlock()
	defer func() {
		pool.mu.Lock()
		pool.cancelledDuringScan = nil
		pool.mu.Unlock()
	}()

	rowsRead := int64(0)
	defer func() { pool.metrics.rowsRead.Record(ctx, rowsRead) }()
	var after *domain.StaleCursor
	for ctx.Err() == nil {
		trips, err := pool.source.FindStale(ctx, pool.cfg.StaleAfter, pool.cfg.BatchSize, after)
		if err != nil {
			if ctx.Err() == nil {
				span.RecordError(err)
				span.SetStatus(codes.Error, "stale trip lookup failed")
				pool.logger.WarnContext(ctx, "stale trip lookup failed", "error", err)
			}
			return
		}
		rowsRead += int64(len(trips))
		if !pool.enqueueBatch(ctx, trips, span.SpanContext()) || len(trips) < pool.cfg.BatchSize {
			return
		}
		last := trips[len(trips)-1]
		after = &domain.StaleCursor{LastActivityAt: last.LastActivityAt, TripID: last.TripID}
	}
}

func (pool *Pool) enqueueBatch(ctx context.Context, trips []domain.StaleTrip, scanSpan trace.SpanContext) bool {
	for _, trip := range trips {
		if ctx.Err() != nil {
			return false
		}
		result, dropped := pool.enqueue(trip, scanSpan)
		if result != "" {
			pool.metrics.checks.Add(ctx, 1, metric.WithAttributes(resultAttribute.String(result)))
		}
		if dropped != nil {
			if result == resultQueued {
				pool.metrics.checks.Add(ctx, 1, metric.WithAttributes(resultAttribute.String(resultDropped)))
			}
			pool.logger.WarnContext(ctx, "position request queue full", "dropped", 1,
				"trip_id", dropped.trip.TripID, "evicted", result == resultQueued)
			return false
		}
	}
	return true
}
