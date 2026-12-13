package createposition

import (
	"context"
	"fmt"
	"time"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
)

type Usecase struct {
	repository tripRepository
	tx         txManager
	requests   positionRequests
	events     events
}

func New(repository tripRepository, tx txManager, requests positionRequests, events events) *Usecase {
	return &Usecase{repository: repository, tx: tx, requests: requests, events: events}
}

func (service *Usecase) Execute(ctx context.Context, position domain.Position) (domain.Position, error) {
	if err := position.Validate(time.Now()); err != nil {
		return domain.Position{}, err
	}
	position.RecordedAt = position.RecordedAt.UTC().Truncate(time.Microsecond)
	err := service.tx.Do(ctx, func(ctx context.Context) error {
		trip, err := service.repository.GetForUpdate(ctx, position.TripID)
		if err != nil {
			return err
		}
		if trip.Status != domain.StatusActive {
			return domain.ErrTripCompleted
		}
		position.ID, err = service.repository.InsertPosition(ctx, position)
		if err != nil {
			return err
		}
		return service.repository.UpdateLastPosition(ctx, position.TripID, position.RecordedAt)
	})
	if err != nil {
		return domain.Position{}, fmt.Errorf("save position: %w", err)
	}
	service.requests.Cancel(ctx, position.TripID)
	service.events.PositionSaved(ctx, position.TripID)
	return position, nil
}
