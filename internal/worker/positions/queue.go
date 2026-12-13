package positions

import (
	"bytes"
	"context"
	"slices"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
)

func (pool *Pool) Cancel(ctx context.Context, id uuid.UUID) {
	pool.mu.Lock()
	if pool.cancelledDuringScan != nil {
		pool.cancelledDuringScan[id] = struct{}{}
	}
	item := pool.pending[id]
	removed := item != nil && !item.started
	if removed {
		index := slices.Index(pool.queue, item)
		pool.queue = slices.Delete(pool.queue, index, index+1)
		delete(pool.pending, id)
	}
	pool.mu.Unlock()

	if removed {
		pool.metrics.requests.Add(ctx, 1, metric.WithAttributes(resultAttribute.String(resultCancelled)))
	}
}

func (pool *Pool) enqueue(trip domain.StaleTrip, scanSpan trace.SpanContext) (string, *task) {
	pool.mu.Lock()
	defer pool.mu.Unlock()
	if _, cancelled := pool.cancelledDuringScan[trip.TripID]; cancelled {
		return "", nil
	}
	if pool.pending[trip.TripID] != nil {
		return resultDuplicate, nil
	}

	item := &task{trip: trip, scanSpan: scanSpan}
	var dropped *task
	if len(pool.queue) == pool.cfg.QueueSize {
		last := len(pool.queue) - 1
		newest := pool.queue[last]
		if !trip.LastActivityAt.Before(newest.trip.LastActivityAt) {
			return resultDropped, item
		}
		dropped = newest
		pool.queue = slices.Delete(pool.queue, last, last+1)
		delete(pool.pending, newest.trip.TripID)
	}

	index, _ := slices.BinarySearchFunc(pool.queue, item, compareTasks)
	pool.queue = slices.Insert(pool.queue, index, item)
	pool.pending[trip.TripID] = item
	pool.ready.Signal()
	return resultQueued, dropped
}

func compareTasks(left, right *task) int {
	if order := left.trip.LastActivityAt.Compare(right.trip.LastActivityAt); order != 0 {
		return order
	}
	return bytes.Compare(left.trip.TripID[:], right.trip.TripID[:])
}

func (pool *Pool) take(ctx context.Context) *task {
	pool.mu.Lock()
	defer pool.mu.Unlock()
	for len(pool.queue) == 0 && !pool.queueClosed && ctx.Err() == nil {
		pool.ready.Wait()
	}
	if len(pool.queue) == 0 || ctx.Err() != nil {
		return nil
	}
	item := pool.queue[0]
	pool.queue = slices.Delete(pool.queue, 0, 1)
	item.started = true
	return item
}

func (pool *Pool) finish(item *task) {
	pool.mu.Lock()
	defer pool.mu.Unlock()
	delete(pool.pending, item.trip.TripID)
}

func (pool *Pool) queueSize() int {
	pool.mu.Lock()
	defer pool.mu.Unlock()
	return len(pool.queue)
}
