-- +goose NO TRANSACTION

-- +goose Up
CREATE INDEX CONCURRENTLY trips_stale_active_idx
    ON trips (COALESCE(last_position_at, started_at), id)
    WHERE status = 'active';

-- +goose Down
DROP INDEX CONCURRENTLY trips_stale_active_idx;
