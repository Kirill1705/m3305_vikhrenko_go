package positions

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
)

const testBatchSize = 100

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func testPool(t *testing.T, workers, capacity int) (*Pool, *MocktripSource, *MockpushGateway) {
	t.Helper()
	controller := gomock.NewController(t)
	source := NewMocktripSource(controller)
	push := NewMockpushGateway(controller)
	pool, err := New(Config{CheckInterval: 30 * time.Second, StaleAfter: time.Minute, BatchSize: testBatchSize, Workers: workers, QueueSize: capacity},
		source, push, slog.New(slog.DiscardHandler), tracenoop.NewTracerProvider().Tracer("test"),
		noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := pool.Stop(ctx); err != nil {
			t.Error(err)
		}
	})
	return pool, source, push
}

func tickManually(t *testing.T, pool *Pool) chan time.Time {
	t.Helper()
	fakeTicker := NewMockticker(gomock.NewController(t))
	ticks := make(chan time.Time, 1)
	fakeTicker.EXPECT().Ticks().Return((<-chan time.Time)(ticks)).AnyTimes()
	fakeTicker.EXPECT().Stop()
	pool.newTicker = func(time.Duration) ticker { return fakeTicker }
	return ticks
}

func await[T any](t *testing.T, channel <-chan T) T {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	select {
	case value := <-channel:
		return value
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		var zero T
		return zero
	}
}

func TestScanDeduplicatesQueuedTrip(t *testing.T) {
	pool, source, _ := testPool(t, 1, 2)
	trip := domain.StaleTrip{TripID: uuid.New()}
	source.EXPECT().FindStale(gomock.Any(), time.Minute, testBatchSize, nil).Return([]domain.StaleTrip{trip}, nil).Times(2)
	pool.scanOnce(t.Context())
	pool.scanOnce(t.Context())
	if pool.queueSize() != 1 {
		t.Fatal("repeated scan enqueued the same trip twice")
	}
}

func TestCoordinateDuringScan(t *testing.T) {
	pool, source, _ := testPool(t, 1, 1)
	trip := domain.StaleTrip{TripID: uuid.New()}
	source.EXPECT().FindStale(gomock.Any(), time.Minute, testBatchSize, nil).
		DoAndReturn(func(ctx context.Context, _ time.Duration, _ int, _ *domain.StaleCursor) ([]domain.StaleTrip, error) {
			pool.Cancel(ctx, trip.TripID)
			return []domain.StaleTrip{trip}, nil
		})
	pool.scanOnce(t.Context())
	if len(pool.queue) != 0 {
		t.Fatal("queued trip from an outdated scan")
	}
}

func TestWorkersContinueAfterPushFailure(t *testing.T) {
	pool, source, push := testPool(t, 2, 3)
	ticks := tickManually(t, pool)
	trips := []domain.StaleTrip{{TripID: uuid.New()}, {TripID: uuid.New()}, {TripID: uuid.New()}}
	started := make(chan uuid.UUID, len(trips))
	release := make(chan struct{})
	source.EXPECT().FindStale(gomock.Any(), time.Minute, testBatchSize, nil).Return(trips, nil)
	for _, trip := range trips {
		push.EXPECT().RequestPosition(gomock.Any(), trip).
			DoAndReturn(func(ctx context.Context, task domain.StaleTrip) error {
				started <- task.TripID
				select {
				case <-release:
					if task == trips[0] {
						return errors.New("push failure")
					}
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			})
	}

	pool.Start(t.Context())
	ticks <- time.Now()
	await(t, started)
	await(t, started)
	if active := pool.active.Load(); active != 2 {
		t.Fatalf("active workers: %d", active)
	}
	select {
	case <-started:
		t.Fatal("third task started while both workers were busy")
	default:
	}

	close(release)
	await(t, started)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := pool.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if len(pool.queue) != 0 || pool.active.Load() != 0 {
		t.Fatal("queued or running jobs remained after stop")
	}
}

func TestContextCancellation(t *testing.T) {
	pool, source, push := testPool(t, 1, 1)
	ticks := tickManually(t, pool)
	trip := domain.StaleTrip{TripID: uuid.New()}
	started := make(chan struct{})
	source.EXPECT().FindStale(gomock.Any(), time.Minute, testBatchSize, nil).Return([]domain.StaleTrip{trip}, nil)
	push.EXPECT().RequestPosition(gomock.Any(), trip).DoAndReturn(func(ctx context.Context, _ domain.StaleTrip) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	pool.Start(ctx)
	ticks <- time.Now()
	await(t, started)
	cancel()
	await(t, pool.done)
}

func TestStopDrainsQueue(t *testing.T) {
	pool, _, push := testPool(t, 1, 3)
	for range 3 {
		trip := domain.StaleTrip{TripID: uuid.New()}
		if result, _ := pool.enqueue(trip, trace.SpanContext{}); result != resultQueued {
			t.Fatalf("enqueue for shutdown test: %s", result)
		}
		push.EXPECT().RequestPosition(gomock.Any(), trip)
	}
	pool.Start(t.Context())
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := pool.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if len(pool.queue) != 0 || pool.active.Load() != 0 {
		t.Fatal("queued or running jobs remained after stop")
	}
}

func TestStopCancelsOnDeadline(t *testing.T) {
	pool, _, push := testPool(t, 1, 1)
	trip := domain.StaleTrip{TripID: uuid.New()}
	if result, _ := pool.enqueue(trip, trace.SpanContext{}); result != resultQueued {
		t.Fatalf("enqueue for timeout test: %s", result)
	}
	started := make(chan struct{})
	push.EXPECT().RequestPosition(gomock.Any(), trip).DoAndReturn(func(ctx context.Context, _ domain.StaleTrip) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})
	pool.Start(t.Context())
	await(t, started)

	ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	if err := pool.Stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("stop: got %v, want DeadlineExceeded", err)
	}
	await(t, pool.done)
}
