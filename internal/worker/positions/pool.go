package positions

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
)

const (
	resultQueued    = "queued"
	resultDuplicate = "duplicate"
	resultDropped   = "dropped"
	resultSuccess   = "success"
	resultError     = "error"
	resultCancelled = "cancelled"
)

type Config struct {
	CheckInterval time.Duration
	StaleAfter    time.Duration
	BatchSize     int
	Workers       int
	QueueSize     int
}

type task struct {
	trip     domain.StaleTrip
	scanSpan trace.SpanContext
	started  bool
}

type Pool struct {
	cfg       Config
	source    tripSource
	push      pushGateway
	logger    *slog.Logger
	tracer    trace.Tracer
	metrics   metrics
	newTicker func(time.Duration) ticker

	queue               []*task
	mu                  sync.Mutex
	ready               *sync.Cond
	queueClosed         bool
	pending             map[uuid.UUID]*task
	cancelledDuringScan map[uuid.UUID]struct{}
	active              atomic.Int64

	cancelScan    context.CancelFunc
	cancelWorkers context.CancelFunc
	done          chan struct{}
}

type realTicker struct{ *time.Ticker }

func (ticker realTicker) Ticks() <-chan time.Time { return ticker.C }

func New(cfg Config, source tripSource, push pushGateway, logger *slog.Logger, tracer trace.Tracer, meter metric.Meter) (*Pool, error) {
	pool := &Pool{
		cfg: cfg, source: source, push: push, logger: logger, tracer: tracer,
		newTicker: func(interval time.Duration) ticker { return realTicker{time.NewTicker(interval)} },
		queue:     make([]*task, 0, cfg.QueueSize), pending: make(map[uuid.UUID]*task),
	}
	pool.ready = sync.NewCond(&pool.mu)
	instruments, err := newMetrics(meter, pool)
	if err != nil {
		return nil, err
	}
	pool.metrics = instruments
	return pool, nil
}

func (pool *Pool) Start(ctx context.Context) {
	workerCtx, cancelWorkers := context.WithCancel(ctx)
	scanCtx, cancelScan := context.WithCancel(workerCtx)
	pool.cancelWorkers = cancelWorkers
	pool.cancelScan = cancelScan
	pool.done = make(chan struct{})
	go pool.run(scanCtx, workerCtx)
}

func (pool *Pool) run(scanCtx, workerCtx context.Context) {
	defer close(pool.done)
	defer pool.cancelWorkers()

	var workers sync.WaitGroup
	for range pool.cfg.Workers {
		workers.Go(func() { pool.work(workerCtx) })
	}
	pool.scan(scanCtx)
	pool.mu.Lock()
	pool.queueClosed = true
	pool.ready.Broadcast()
	pool.mu.Unlock()
	workers.Wait()
}

func (pool *Pool) Stop(ctx context.Context) error {
	if pool.done == nil {
		return nil
	}
	pool.cancelScan()
	select {
	case <-pool.done:
		return nil
	case <-ctx.Done():
		pool.cancelWorkers()
		return ctx.Err()
	}
}
