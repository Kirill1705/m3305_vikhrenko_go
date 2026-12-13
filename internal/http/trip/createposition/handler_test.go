package createposition_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/Kirill1705/m3305_vikhrenko_go/api"
	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/http/trip/createposition"
)

func TestCreatePositionHandler(t *testing.T) {
	usecase := NewMockusecase(gomock.NewController(t))
	at := time.Date(2026, 8, 24, 12, 0, 5, 0, time.UTC)
	point := domain.Position{TripID: uuid.New(), RecordedAt: at, Coordinates: domain.Coordinates{Latitude: 59.93, Longitude: 30.33}}
	saved := point
	saved.ID = 42
	usecase.EXPECT().Execute(gomock.Any(), point).Return(saved, nil)

	body := strings.NewReader(`{"coordinates":{"latitude":59.93,"longitude":30.33},"recorded_at":"2026-08-24T12:00:05Z"}`)
	request := httptest.NewRequest(http.MethodPost, "/", body)
	writer := httptest.NewRecorder()
	createposition.New(usecase).Handle(writer, request, point.TripID)
	var response api.TripPosition
	if err := json.Unmarshal(writer.Body.Bytes(), &response); err != nil || writer.Code != http.StatusCreated ||
		response.Id != saved.ID || response.TripId != point.TripID || !response.RecordedAt.Equal(at) {
		t.Fatalf("unexpected response: %d %s (%v)", writer.Code, writer.Body, err)
	}
}
