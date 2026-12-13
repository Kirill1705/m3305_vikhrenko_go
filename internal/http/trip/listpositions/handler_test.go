package listpositions_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/Kirill1705/m3305_vikhrenko_go/internal/http/trip/listpositions"
)

func TestEmptyRouteIsAnArray(t *testing.T) {
	usecase := NewMockusecase(gomock.NewController(t))
	id := uuid.New()
	usecase.EXPECT().Execute(gomock.Any(), id).Return(nil, nil)
	writer := httptest.NewRecorder()
	listpositions.New(usecase).Handle(writer, httptest.NewRequest(http.MethodGet, "/", nil), id)
	if writer.Code != http.StatusOK || strings.TrimSpace(writer.Body.String()) != `{"positions":[]}` {
		t.Fatalf("unexpected response: %d %s", writer.Code, writer.Body)
	}
}
