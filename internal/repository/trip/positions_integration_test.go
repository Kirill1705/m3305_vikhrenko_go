//go:build integration

package trip_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/infra/postgres/transaction"
	repository "github.com/Kirill1705/m3305_vikhrenko_go/internal/repository/trip"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/usecase/trip/createposition"
)

func insertTrip(t *testing.T, repo *repository.Repository, at time.Time) domain.Trip {
	t.Helper()
	value := domain.Trip{Id: uuid.New(), UserId: uuid.New(), DriverId: uuid.New(), Status: domain.StatusActive, StartedAt: at}
	if err := repo.Insert(t.Context(), value); err != nil {
		t.Fatal(err)
	}
	return value
}

func TestFindStale(t *testing.T) {
	repo := repository.NewRepository(testPool(t), time.Second)
	now := time.Now()
	oldest := insertTrip(t, repo, now.Add(-10*time.Minute))
	noPosition := insertTrip(t, repo, now.Add(-5*time.Minute))
	recentPosition := insertTrip(t, repo, now.Add(-7*time.Minute))
	insertTrip(t, repo, now.Add(-10*time.Second))
	completed := insertTrip(t, repo, now.Add(-4*time.Minute))
	if err := repo.Complete(t.Context(), completed.Id, now); err != nil {
		t.Fatal(err)
	}
	if err := repo.UpdateLastPosition(t.Context(), recentPosition.Id, now.Add(-10*time.Second)); err != nil {
		t.Fatal(err)
	}
	got, err := repo.FindStale(t.Context(), time.Minute, 10, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].TripID != oldest.Id || got[1].TripID != noPosition.Id || got[1].DriverID != noPosition.DriverId {
		t.Fatalf("unexpected stale trips: %+v", got)
	}
}

type positionEffects struct{}

func (positionEffects) Cancel(context.Context, uuid.UUID)              {}
func (positionEffects) PositionSaved(context.Context, domain.Position) {}

type failUpdate struct {
	*repository.Repository
	failure error
}

func (repo failUpdate) UpdateLastPosition(ctx context.Context, id uuid.UUID, at time.Time) error {
	if err := repo.Repository.UpdateLastPosition(ctx, id, at); err != nil {
		return err
	}
	return repo.failure
}

func TestPositionPersistenceAndRollback(t *testing.T) {
	pool := testPool(t)
	repo := repository.NewRepository(pool, time.Second)
	tx := transaction.NewTransactionManager(pool, time.Second)
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Microsecond)
	trip := insertTrip(t, repo, now.Add(-time.Hour))
	service := createposition.New(repo, tx, positionEffects{}, positionEffects{})

	point := domain.Position{TripID: trip.Id, RecordedAt: now.Add(-time.Minute)}
	newest, err := service.Execute(ctx, point)
	if err != nil {
		t.Fatal(err)
	}
	point.RecordedAt = point.RecordedAt.Add(-time.Minute)
	older, err := service.Execute(ctx, point)
	if err != nil {
		t.Fatal(err)
	}
	tie, err := service.Execute(ctx, point)
	if err != nil {
		t.Fatal(err)
	}

	point.RecordedAt = now
	failure := errors.New("force rollback after the last_position_at update")
	failing := createposition.New(failUpdate{Repository: repo, failure: failure}, tx, positionEffects{}, positionEffects{})
	if _, err := failing.Execute(ctx, point); !errors.Is(err, failure) {
		t.Fatalf("expected forced rollback, got %v", err)
	}

	got, err := repo.Get(ctx, trip.Id)
	if err != nil || got.LastPositionAt == nil || !newest.RecordedAt.Equal(*got.LastPositionAt) {
		t.Fatalf("last position should stay at %s, got %v (%v)", newest.RecordedAt, got.LastPositionAt, err)
	}
	points, err := repo.ListPositions(ctx, trip.Id)
	if err != nil || len(points) != 3 || points[0].ID != older.ID || points[1].ID != tie.ID || points[2].ID != newest.ID {
		t.Fatalf("unexpected position list after rollback: %+v (%v)", points, err)
	}
}

func TestFindStaleBatchBoundaryWithEqualActivity(t *testing.T) {
	repo := repository.NewRepository(testPool(t), time.Second)
	ctx := t.Context()
	at := time.Now().UTC().Truncate(time.Microsecond).Add(-10 * time.Minute)
	earlier := insertTrip(t, repo, at.Add(-time.Minute))
	lastMeasured := insertTrip(t, repo, at.Add(-2*time.Minute))
	if err := repo.UpdateLastPosition(ctx, lastMeasured.Id, at); err != nil {
		t.Fatal(err)
	}
	ties := []domain.Trip{lastMeasured, insertTrip(t, repo, at), insertTrip(t, repo, at), insertTrip(t, repo, at)}
	slices.SortFunc(ties, func(a, b domain.Trip) int { return strings.Compare(a.Id.String(), b.Id.String()) })
	later := insertTrip(t, repo, at.Add(time.Minute))
	expected := append([]domain.Trip{earlier}, ties...)
	expected = append(expected, later)

	const limit = 2
	var cursor *domain.StaleCursor
	for batchStart := 0; batchStart < len(expected); batchStart += limit {
		batch, err := repo.FindStale(ctx, time.Minute, limit, cursor)
		if err != nil || len(batch) != limit {
			t.Fatalf("expected %d trips from cursor %+v, got %+v (%v)", limit, cursor, batch, err)
		}
		for index, trip := range batch {
			if trip.TripID != expected[batchStart+index].Id || trip.DriverID != expected[batchStart+index].DriverId {
				t.Fatalf("wrong trip at index %d: %+v", batchStart+index, trip)
			}
		}
		last := batch[len(batch)-1]
		cursor = &domain.StaleCursor{LastActivityAt: last.LastActivityAt, TripID: last.TripID}
	}
	remaining, err := repo.FindStale(ctx, time.Minute, limit, cursor)
	if err != nil || len(remaining) != 0 {
		t.Fatalf("cursor should exhaust the records, got %+v (%v)", remaining, err)
	}
}
