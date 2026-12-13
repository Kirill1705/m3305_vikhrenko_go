//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package createposition

import (
	"context"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
)

type usecase interface {
	Execute(context.Context, domain.Position) (domain.Position, error)
}
