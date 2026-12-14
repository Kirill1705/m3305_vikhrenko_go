//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}
package trip

import (
	"context"

	"github.com/google/uuid"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/model"
)

type creator interface {
	Execute(context.Context, domain.TripData, *uuid.UUID) (model.CreateResult, error)
}

type getter interface {
	Execute(context.Context, uuid.UUID) (domain.Trip, error)
}

type positionSaver interface {
	Execute(context.Context, domain.Position) (domain.Position, error)
}

type positionLister interface {
	Execute(context.Context, uuid.UUID) ([]domain.Position, error)
}
