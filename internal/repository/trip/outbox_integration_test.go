//go:build integration

package trip_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/goleak"

	"github.com/Kirill1705/m3305_vikhrenko_go/internal/config"
	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/infra/postgres/transaction"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/infra/retry"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/model"
	outboxrepo "github.com/Kirill1705/m3305_vikhrenko_go/internal/repository/outbox"
	repository "github.com/Kirill1705/m3305_vikhrenko_go/internal/repository/trip"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/usecase/trip/finish"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/worker/outbox"
)

type finishNotifications struct{}

func (finishNotifications) Completed(context.Context, domain.Trip) {}
func (finishNotifications) Cancel(context.Context, uuid.UUID)      {}

func TestFinishOutboxTransaction(t *testing.T) {
	pool := testPool(t)
	tx := transaction.NewTransactionManager(pool, time.Second)
	repo := repository.NewRepository(pool, time.Second)
	events := outboxrepo.New(pool, time.Second)
	notifications := finishNotifications{}
	service := finish.New(repo, tx, notifications, notifications, events)
	ctx := t.Context()
	trip := domain.Trip{
		Id: uuid.New(), UserId: uuid.New(), DriverId: uuid.New(),
		Status: domain.StatusActive, StartedAt: time.Now().UTC(),
	}
	if err := repo.Insert(ctx, trip); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "ALTER TABLE outbox_events ADD CONSTRAINT force_failure CHECK (false)"); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Execute(ctx, trip.Id); err == nil {
		t.Fatal("finish committed despite an outbox insert failure")
	}
	current, err := repo.Get(ctx, trip.Id)
	if err != nil || current.Status != domain.StatusActive {
		t.Fatalf("trip was not rolled back: %s (%v)", current.Status, err)
	}
	var history int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM trip_status_history WHERE trip_id=$1", trip.Id).Scan(&history); err != nil || history != 0 {
		t.Fatalf("history was not rolled back: %d (%v)", history, err)
	}
	if _, err := pool.Exec(ctx, "ALTER TABLE outbox_events DROP CONSTRAINT force_failure"); err != nil {
		t.Fatal(err)
	}
	current, err = service.Execute(ctx, trip.Id)
	if err != nil || current.Status != domain.StatusCompleted {
		t.Fatalf("finish failed: %s (%v)", current.Status, err)
	}
	count, _, err := events.Pending(ctx)
	if err != nil || count != 1 {
		t.Fatalf("expected one persisted event, got %d (%v)", count, err)
	}
}

type testSender func(context.Context, model.OutboxEvent) error

func (send testSender) Publish(ctx context.Context, event model.OutboxEvent) error {
	return send(ctx, event)
}

func TestOutboxRecoveryAndOrdering(t *testing.T) {
	pool := testPool(t)
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	repo := outboxrepo.New(pool, time.Second)
	tx := transaction.NewTransactionManager(pool, 5*time.Second)
	logger := slog.New(slog.DiscardHandler)
	meter := noop.NewMeterProvider().Meter("outbox")
	settings := config.Outbox{PollInterval: time.Hour, BatchSize: 10}
	backoff := retry.Backoff{Initial: time.Minute, Max: time.Minute, Multiplier: 2}

	travel := uuid.New()
	first := uuid.New()
	second := uuid.New()
	_, err := pool.Exec(ctx, `
		INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, payload, created_at)
		VALUES ($1, 'trip', $3, 'trip.completed', '{}', now() - interval '1 second'),
		       ($2, 'trip', $3, 'trip.completed', '{}', now())`, first, second, travel)
	if err != nil {
		t.Fatal(err)
	}

	sends := make(chan uuid.UUID, 4)
	offline, err := outbox.New(settings, repo, tx, testSender(func(_ context.Context, event model.OutboxEvent) error {
		sends <- event.ID
		return errors.New("broker unavailable")
	}), backoff, logger, meter)
	if err != nil {
		t.Fatal(err)
	}
	if err := offline.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	var attempts int
	var lastError string
	var postponed bool
	err = pool.QueryRow(ctx, `
		SELECT attempts, last_error, next_attempt_at > now() AND published_at IS NULL
		FROM outbox_events WHERE id=$1`, first).Scan(&attempts, &lastError, &postponed)
	if err != nil || attempts != 1 || lastError == "" || !postponed {
		t.Fatalf("event not rescheduled: attempts=%d error=%q postponed=%t (%v)", attempts, lastError, postponed, err)
	}
	ids, err := repo.ReadyIDs(ctx, 10)
	if err != nil || len(ids) != 0 {
		t.Fatalf("later event passed the delayed one: %v (%v)", ids, err)
	}
	if got := getOutboxSend(t, ctx, sends); got != first {
		t.Fatalf("published %s before %s", got, first)
	}

	if _, err := pool.Exec(ctx, "UPDATE outbox_events SET next_attempt_at=now() WHERE id=$1", first); err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	sender := testSender(func(ctx context.Context, event model.OutboxEvent) error {
		sends <- event.ID
		if event.ID == first {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-release:
			}
		}
		return nil
	})
	primary, err := outbox.New(settings, repo, tx, sender, backoff, logger, meter)
	if err != nil {
		t.Fatal(err)
	}
	replica, err := outbox.New(settings, repo, tx, sender, backoff, logger, meter)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- primary.Drain(ctx) }()
	defer func() {
		cancel()
		if done != nil {
			if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		}
	}()
	if got := getOutboxSend(t, ctx, sends); got != first {
		t.Fatalf("retry changed event ID: %s", got)
	}
	replicaCtx, stopReplica := context.WithTimeout(ctx, time.Second)
	defer stopReplica()
	if err := replica.Drain(replicaCtx); err != nil {
		t.Fatalf("second replica did not skip locked event: %v", err)
	}
	close(release)
	err = <-done
	done = nil
	if err != nil {
		t.Fatal(err)
	}
	if err := replica.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if got := getOutboxSend(t, ctx, sends); got != second || len(sends) != 0 {
		t.Fatalf("incorrect publications after recovery: first=%s queued=%d", got, len(sends))
	}
	if count, _, err := repo.Pending(ctx); err != nil || count != 0 {
		t.Fatalf("events still pending: %d (%v)", count, err)
	}
}

func getOutboxSend(t *testing.T, ctx context.Context, sends <-chan uuid.UUID) uuid.UUID {
	t.Helper()
	select {
	case id := <-sends:
		return id
	case <-ctx.Done():
		t.Fatal("expected an outbox send")
		return uuid.Nil
	}
}
