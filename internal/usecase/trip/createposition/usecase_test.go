package createposition_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/usecase/trip/createposition"
)

func TestPositionSavedAfterCommit(t *testing.T) {
	controller := gomock.NewController(t)
	repo := NewMocktripRepository(controller)
	tx := NewMocktxManager(controller)
	requests := NewMockpositionRequests(controller)
	events := NewMockevents(controller)
	point := domain.Position{TripID: uuid.New(), RecordedAt: time.Now().UTC().Truncate(time.Microsecond)}
	const id int64 = 42
	committed := false
	tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
		err := fn(ctx)
		committed = err == nil
		return err
	})
	gomock.InOrder(
		repo.EXPECT().GetForUpdate(gomock.Any(), point.TripID).Return(domain.Trip{Status: domain.StatusActive}, nil),
		repo.EXPECT().InsertPosition(gomock.Any(), point).Return(id, nil),
		repo.EXPECT().UpdateLastPosition(gomock.Any(), point.TripID, point.RecordedAt),
		requests.EXPECT().Cancel(gomock.Any(), point.TripID).Do(func(context.Context, uuid.UUID) {
			if !committed {
				t.Error("queued request was cancelled before commit")
			}
		}),
		events.EXPECT().PositionSaved(gomock.Any(), domain.Position{ID: id, TripID: point.TripID, RecordedAt: point.RecordedAt}),
	)
	got, err := createposition.New(repo, tx, requests, events).Execute(t.Context(), point)
	if err != nil || got.ID != id {
		t.Fatalf("save position: %+v (%v)", got, err)
	}
}
