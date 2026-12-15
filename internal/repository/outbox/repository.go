package outbox

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/infra/postgres/transaction"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/model"
)

type Repository struct {
	pool    *pgxpool.Pool
	timeout time.Duration
}

func New(pool *pgxpool.Pool, timeout time.Duration) *Repository {
	return &Repository{pool: pool, timeout: timeout}
}

func (r *Repository) AddCompleted(ctx context.Context, trip domain.Trip) error {
	tx := transaction.FromContext(ctx)
	if tx == nil {
		return errors.New("inserting an outbox event requires a transaction")
	}
	event, err := model.NewTripCompleted(trip)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	_, err = tx.Exec(ctx, `
		INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, payload, created_at)
		VALUES ($1, 'trip', $2, $3, $4, clock_timestamp())`,
		event.ID, event.AggregateID, event.Type, event.Payload)
	if err != nil {
		return fmt.Errorf("insert outbox event: %w", err)
	}
	return nil
}

func (r *Repository) ReadyIDs(ctx context.Context, limit int) ([]uuid.UUID, error) {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	rows, err := r.pool.Query(ctx, `
		SELECT event.id FROM outbox_events event
		WHERE event.published_at IS NULL AND event.next_attempt_at <= now()
		  AND NOT EXISTS (
			SELECT 1 FROM outbox_events older
			WHERE older.published_at IS NULL
			  AND older.aggregate_type = event.aggregate_type AND older.aggregate_id = event.aggregate_id
			  AND (older.created_at, older.id) < (event.created_at, event.id)
		  )
		ORDER BY event.next_attempt_at, event.created_at, event.id
		LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("query ready outbox events: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		return nil, fmt.Errorf("read ready outbox events: %w", err)
	}
	return ids, nil
}

func (r *Repository) Lock(ctx context.Context, id uuid.UUID) (model.OutboxEvent, bool, error) {
	tx := transaction.FromContext(ctx)
	if tx == nil {
		return model.OutboxEvent{}, false, errors.New("locking an outbox event requires a transaction")
	}
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	var event model.OutboxEvent
	err := tx.QueryRow(ctx, `
		SELECT id, aggregate_id, event_type, payload, attempts
		FROM outbox_events WHERE id = $1 AND published_at IS NULL AND next_attempt_at <= now()
		FOR UPDATE SKIP LOCKED`, id).Scan(&event.ID, &event.AggregateID, &event.Type, &event.Payload, &event.Attempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return model.OutboxEvent{}, false, nil
	}
	if err != nil {
		return model.OutboxEvent{}, false, fmt.Errorf("lock outbox event: %w", err)
	}
	return event, true, nil
}

func (r *Repository) MarkPublished(ctx context.Context, id uuid.UUID) error {
	return r.update(ctx, `UPDATE outbox_events SET published_at = clock_timestamp(), last_error = NULL WHERE id = $1`, id)
}

func (r *Repository) MarkFailed(ctx context.Context, id uuid.UUID, next time.Time, cause error) error {
	return r.update(ctx, `
		UPDATE outbox_events
		SET attempts = attempts + 1, next_attempt_at = $2, last_error = $3
		WHERE id = $1`, id, next, cause.Error())
}

func (r *Repository) update(ctx context.Context, query string, args ...any) error {
	tx := transaction.FromContext(ctx)
	if tx == nil {
		return errors.New("updating an outbox event requires a transaction")
	}
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	if _, err := tx.Exec(ctx, query, args...); err != nil {
		return fmt.Errorf("update outbox event: %w", err)
	}
	return nil
}

func (r *Repository) Pending(ctx context.Context) (int64, *time.Time, error) {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	var count int64
	var oldest *time.Time
	err := r.pool.QueryRow(ctx, `SELECT count(*), min(created_at) FROM outbox_events WHERE published_at IS NULL`).Scan(&count, &oldest)
	if err != nil {
		return 0, nil, fmt.Errorf("measure outbox backlog: %w", err)
	}
	return count, oldest, nil
}
