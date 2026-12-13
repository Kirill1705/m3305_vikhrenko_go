//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}
package positions

import (
	"context"
	"time"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
)

type tripSource interface {
	FindStale(context.Context, time.Duration, int, *domain.StaleCursor) ([]domain.StaleTrip, error)
}

type pushGateway interface {
	RequestPosition(context.Context, domain.StaleTrip) error
}

type ticker interface {
	Ticks() <-chan time.Time
	Stop()
}
