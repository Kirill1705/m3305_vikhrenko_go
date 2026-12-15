package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/Kirill1705/m3305_vikhrenko_go/internal/config"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/infra/postgres/transaction"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/infra/retry"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/model"
	repo "github.com/Kirill1705/m3305_vikhrenko_go/internal/repository/outbox"
)

type eventSender interface {
	Publish(context.Context, model.OutboxEvent) error
}

type Publisher struct {
	cfg       config.Outbox
	repo      *repo.Repository
	tx        *transaction.TransactionManager
	sender    eventSender
	backoff   retry.Backoff
	logger    *slog.Logger
	pending   metric.Int64Gauge
	published metric.Int64Counter
	age       metric.Float64Histogram
}

func New(cfg config.Outbox, repository *repo.Repository, tx *transaction.TransactionManager, sender eventSender, backoff retry.Backoff, logger *slog.Logger, meter metric.Meter) (*Publisher, error) {
	pending, err := meter.Int64Gauge("tripgo.outbox.pending")
	if err != nil {
		return nil, fmt.Errorf("create outbox pending gauge: %w", err)
	}
	published, err := meter.Int64Counter("tripgo.outbox.published")
	if err != nil {
		return nil, fmt.Errorf("create outbox publication counter: %w", err)
	}
	age, err := meter.Float64Histogram("tripgo.outbox.age", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("create outbox age histogram: %w", err)
	}
	return &Publisher{
		cfg: cfg, repo: repository, tx: tx, sender: sender, backoff: backoff,
		logger: logger, pending: pending, published: published, age: age,
	}, nil
}

func (p *Publisher) Run(ctx context.Context) {
	p.logger.InfoContext(ctx, "outbox publisher started")
	defer p.logger.InfoContext(ctx, "outbox publisher stopped")
	ticker := time.NewTicker(p.cfg.PollInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		if err := p.Drain(ctx); err != nil && ctx.Err() == nil {
			p.logger.ErrorContext(ctx, "outbox batch failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (p *Publisher) Drain(ctx context.Context) error {
	count, oldest, err := p.repo.Pending(ctx)
	if err != nil {
		return err
	}
	p.pending.Record(ctx, count)
	if oldest != nil {
		p.age.Record(ctx, max(0, time.Since(*oldest).Seconds()))
	}
	ids, err := p.repo.ReadyIDs(ctx, p.cfg.BatchSize)
	if err != nil {
		return err
	}
	for _, id := range ids {
		if err := p.publish(ctx, id); err != nil {
			return err
		}
	}
	return nil
}

func (p *Publisher) publish(ctx context.Context, id uuid.UUID) error {
	var locked bool
	var publishErr error
	err := p.tx.Do(ctx, func(ctx context.Context) error {
		event, acquired, err := p.repo.Lock(ctx, id)
		if err != nil || !acquired {
			return err
		}
		locked = true
		publishErr = p.sender.Publish(ctx, event)
		if publishErr == nil {
			return p.repo.MarkPublished(ctx, id)
		}
		next := time.Now().Add(p.backoff.Delay(event.Attempts))
		return p.repo.MarkFailed(ctx, id, next, publishErr)
	})
	if err != nil || !locked {
		return err
	}
	result := "ok"
	if publishErr != nil {
		result = "error"
		p.logger.WarnContext(ctx, "outbox event rescheduled", "event_id", id, "error", publishErr)
	}
	p.published.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
	return nil
}
