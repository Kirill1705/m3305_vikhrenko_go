package listpositions

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
)

type Usecase struct{ repository tripRepository }

func New(repository tripRepository) *Usecase {
	return &Usecase{repository: repository}
}

func (service *Usecase) Execute(ctx context.Context, id uuid.UUID) ([]domain.Position, error) {
	if _, err := service.repository.Get(ctx, id); err != nil {
		return nil, fmt.Errorf("get trip for positions: %w", err)
	}
	return service.repository.ListPositions(ctx, id)
}
