package listpositions_test

import (
	"errors"
	"testing"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/usecase/trip/listpositions"
)

func TestMissingTripDoesNotReturnAnEmptyRoute(t *testing.T) {
	repo := NewMocktripRepository(gomock.NewController(t))
	id := uuid.New()
	repo.EXPECT().Get(gomock.Any(), id).Return(domain.Trip{}, domain.ErrTripNotFound)
	if _, err := listpositions.New(repo).Execute(t.Context(), id); !errors.Is(err, domain.ErrTripNotFound) {
		t.Fatalf("expected trip not found, got %v", err)
	}
}
