//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}
package tripcommands

import (
	"context"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
)

type tripCreator interface {
	ExecuteCommand(context.Context, uuid.UUID, domain.TripData) (duplicate bool, err error)
}

type publisher interface {
	Publish(context.Context, *kgo.Record) error
}
