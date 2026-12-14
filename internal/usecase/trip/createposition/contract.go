//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package createposition

import (
	"context"
	"time"

	"github.com/google/uuid"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
)

type tripRepository interface {
	GetForUpdate(context.Context, uuid.UUID) (domain.Trip, error)
	InsertPosition(context.Context, domain.Position) (int64, error)
	UpdateLastPosition(context.Context, uuid.UUID, time.Time) error
}

type txManager interface {
	Do(context.Context, func(context.Context) error) error
}

type positionRequests interface {
	Cancel(context.Context, uuid.UUID)
}

type events interface {
	PositionSaved(context.Context, domain.Position)
}
