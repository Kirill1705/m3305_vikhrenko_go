package create

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
)

func (service *Usecase) ExecuteCommand(ctx context.Context, id uuid.UUID, data domain.TripData) (bool, error) {
	if err := domain.Validate(data); err != nil {
		return false, err
	}
	tripID, err := uuid.NewRandom()
	if err != nil {
		return false, fmt.Errorf("generate trip id: %w", err)
	}
	claimed := false
	err = service.tx.Do(ctx, func(ctx context.Context) error {
		inserted, err := service.repository.ClaimCommand(ctx, id, tripID)
		if err != nil || !inserted {
			return err
		}
		claimed = true
		_, err = service.insert(ctx, tripID, data)
		return err
	})
	if err != nil {
		return false, fmt.Errorf("create trip from command: %w", err)
	}
	if claimed {
		service.events.Created(ctx, tripID)
	}
	return !claimed, nil
}
