package positions

import (
	"testing"
	"time"

	"go.uber.org/mock/gomock"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
)

func TestScanReadsAllThreeBatches(t *testing.T) {
	const tripCount = 250
	pool, source, _ := testPool(t, 1, tripCount)
	trips := make([]domain.StaleTrip, tripCount)
	now := time.Now()
	for index := range trips {
		trips[index] = staleTrip(now.Add(time.Duration(index-tripCount) * time.Minute))
	}
	firstBoundary := trips[testBatchSize-1]
	secondBoundary := trips[2*testBatchSize-1]
	gomock.InOrder(
		source.EXPECT().FindStale(gomock.Any(), time.Minute, testBatchSize, nil).
			Return(trips[:testBatchSize], nil),
		source.EXPECT().FindStale(gomock.Any(), time.Minute, testBatchSize,
			&domain.StaleCursor{LastActivityAt: firstBoundary.LastActivityAt, TripID: firstBoundary.TripID}).
			Return(trips[testBatchSize:2*testBatchSize], nil),
		source.EXPECT().FindStale(gomock.Any(), time.Minute, testBatchSize,
			&domain.StaleCursor{LastActivityAt: secondBoundary.LastActivityAt, TripID: secondBoundary.TripID}).
			Return(trips[2*testBatchSize:], nil),
	)

	pool.scanOnce(t.Context())
	if pool.queueSize() != len(trips) {
		t.Fatalf("expected %d queued trips, got %d", len(trips), pool.queueSize())
	}
	for index, trip := range trips {
		if pool.queue[index].trip != trip {
			t.Fatalf("queued trip %d differs from the SQL result", index)
		}
	}
}

func TestScanStopsAtFirstBatchWhenQueueFills(t *testing.T) {
	const queueSize = 50
	pool, source, _ := testPool(t, 1, queueSize)
	firstBatch := make([]domain.StaleTrip, testBatchSize)
	now := time.Now()
	for index := range firstBatch {
		firstBatch[index] = staleTrip(now.Add(time.Duration(index-testBatchSize) * time.Minute))
	}
	source.EXPECT().FindStale(gomock.Any(), time.Minute, testBatchSize, nil).Return(firstBatch, nil)

	pool.scanOnce(t.Context())
	if pool.queueSize() != queueSize || pool.queue[queueSize-1].trip != firstBatch[queueSize-1] {
		t.Fatalf("expected first %d trips in a full queue", queueSize)
	}
}
