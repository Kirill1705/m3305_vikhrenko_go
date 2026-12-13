package positions

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/mock/gomock"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
)

func staleTrip(at time.Time) domain.StaleTrip {
	return domain.StaleTrip{TripID: uuid.New(), LastActivityAt: at}
}

func runAndDrain(t *testing.T, pool *Pool) {
	t.Helper()
	pool.Start(t.Context())
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := pool.Stop(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestWorkersTakeOldestAcrossTicks(t *testing.T) {
	pool, source, push := testPool(t, 1, 3)
	now := time.Now()
	oldest := staleTrip(now.Add(-3 * time.Minute))
	middle := staleTrip(now.Add(-2 * time.Minute))
	newest := staleTrip(now.Add(-time.Minute))

	gomock.InOrder(
		source.EXPECT().FindStale(gomock.Any(), time.Minute, testBatchSize, nil).Return([]domain.StaleTrip{middle, newest}, nil),
		source.EXPECT().FindStale(gomock.Any(), time.Minute, testBatchSize, nil).Return([]domain.StaleTrip{oldest}, nil),
	)
	pool.scanOnce(t.Context())
	pool.scanOnce(t.Context())

	gomock.InOrder(
		push.EXPECT().RequestPosition(gomock.Any(), oldest),
		push.EXPECT().RequestPosition(gomock.Any(), middle),
		push.EXPECT().RequestPosition(gomock.Any(), newest),
	)
	runAndDrain(t, pool)
}

func TestFullQueueKeepsOlderTrips(t *testing.T) {
	pool, _, push := testPool(t, 1, 2)
	now := time.Now()
	oldest := staleTrip(now.Add(-4 * time.Minute))
	middle := staleTrip(now.Add(-3 * time.Minute))
	newer := staleTrip(now.Add(-2 * time.Minute))
	newest := staleTrip(now.Add(-time.Minute))
	span := trace.SpanContext{}

	pool.enqueue(newer, span)
	pool.enqueue(middle, span)
	result, dropped := pool.enqueue(oldest, span)
	if result != resultQueued || dropped == nil || dropped.trip != newer {
		t.Fatalf("older trip should evict the newest queued trip: %s, %v", result, dropped)
	}
	result, dropped = pool.enqueue(newest, span)
	if result != resultDropped || dropped == nil || dropped.trip != newest {
		t.Fatalf("newest trip should be dropped: %s, %v", result, dropped)
	}
	if len(pool.pending) != 2 || pool.pending[newer.TripID] != nil || pool.pending[newest.TripID] != nil {
		t.Fatal("dropped trips still block deduplication")
	}

	gomock.InOrder(
		push.EXPECT().RequestPosition(gomock.Any(), oldest),
		push.EXPECT().RequestPosition(gomock.Any(), middle),
	)
	runAndDrain(t, pool)
}

func TestCancelRemovesWaitingTripAndFreesSlot(t *testing.T) {
	pool, _, push := testPool(t, 1, 1)
	now := time.Now()
	first := staleTrip(now.Add(-2 * time.Minute))
	second := staleTrip(now.Add(-time.Minute))
	span := trace.SpanContext{}
	pool.enqueue(first, span)
	pool.Cancel(t.Context(), first.TripID)
	result, dropped := pool.enqueue(second, span)
	if result != resultQueued || dropped != nil {
		t.Fatalf("cancelled job still takes up a slot: %s, %v", result, dropped)
	}

	push.EXPECT().RequestPosition(gomock.Any(), second)
	runAndDrain(t, pool)
}
