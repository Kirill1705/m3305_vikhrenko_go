package trip

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
)

func (repository *Repository) InsertPosition(ctx context.Context, position domain.Position) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, repository.queryTimeout)
	defer cancel()

	const query = `INSERT INTO trip_positions (trip_id, latitude, longitude, recorded_at)
		VALUES ($1, $2, $3, $4) RETURNING id`
	var id int64
	err := repository.executor(ctx).QueryRow(ctx, query, position.TripID, position.Coordinates.Latitude,
		position.Coordinates.Longitude, position.RecordedAt).Scan(&id)
	if err != nil {
		return 0, fmt.Errorf("insert position: %w", err)
	}
	return id, nil
}

func (repository *Repository) UpdateLastPosition(ctx context.Context, id uuid.UUID, recordedAt time.Time) error {
	ctx, cancel := context.WithTimeout(ctx, repository.queryTimeout)
	defer cancel()

	const query = `UPDATE trips SET last_position_at = GREATEST(last_position_at, $2), updated_at = now()
		WHERE id = $1`
	if _, err := repository.executor(ctx).Exec(ctx, query, id, recordedAt); err != nil {
		return fmt.Errorf("update last position: %w", err)
	}
	return nil
}

func (repository *Repository) ListPositions(ctx context.Context, id uuid.UUID) ([]domain.Position, error) {
	ctx, cancel := context.WithTimeout(ctx, repository.queryTimeout)
	defer cancel()

	const query = `SELECT id, trip_id, latitude, longitude, recorded_at
		FROM trip_positions WHERE trip_id = $1 ORDER BY recorded_at, id`
	rows, err := repository.executor(ctx).Query(ctx, query, id)
	if err != nil {
		return nil, fmt.Errorf("query positions: %w", err)
	}
	positions, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.Position, error) {
		var position domain.Position
		err := row.Scan(&position.ID, &position.TripID, &position.Coordinates.Latitude,
			&position.Coordinates.Longitude, &position.RecordedAt)
		position.RecordedAt = position.RecordedAt.UTC()
		return position, err
	})
	if err != nil {
		return nil, fmt.Errorf("list positions: %w", err)
	}
	return positions, nil
}

func (repository *Repository) FindStale(ctx context.Context, staleAfter time.Duration, limit int, after *domain.StaleCursor) ([]domain.StaleTrip, error) {
	ctx, cancel := context.WithTimeout(ctx, repository.queryTimeout)
	defer cancel()

	const selectStale = `SELECT id, driver_id, COALESCE(last_position_at, started_at) FROM trips
		WHERE status = 'active'
		  AND COALESCE(last_position_at, started_at) < now() - make_interval(secs => $1)`
	const afterCursor = ` AND (COALESCE(last_position_at, started_at), id) > ($3, $4)`
	const orderAndLimit = ` ORDER BY COALESCE(last_position_at, started_at), id LIMIT $2`
	query := selectStale
	args := []any{staleAfter.Seconds(), limit}
	if after != nil {
		query += afterCursor
		args = append(args, after.LastActivityAt, after.TripID)
	}
	query += orderAndLimit
	rows, err := repository.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query stale trips: %w", err)
	}
	trips, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.StaleTrip, error) {
		var trip domain.StaleTrip
		err := row.Scan(&trip.TripID, &trip.DriverID, &trip.LastActivityAt)
		return trip, err
	})
	if err != nil {
		return nil, fmt.Errorf("read stale trips: %w", err)
	}
	return trips, nil
}
