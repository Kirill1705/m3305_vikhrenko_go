package createposition

import (
	"encoding/json"
	"io"
	"net/http"

	"github.com/Kirill1705/m3305_vikhrenko_go/api"
	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/http/response"
)

type Handler struct{ usecase usecase }

func New(usecase usecase) *Handler { return &Handler{usecase: usecase} }

func (h *Handler) Handle(w http.ResponseWriter, r *http.Request, id api.TripId) {
	var input api.CreateTripPositionJSONRequestBody
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		response.Invalid(w, r)
		return
	}
	if decoder.Decode(new(any)) != io.EOF {
		response.Invalid(w, r)
		return
	}

	position, err := h.usecase.Execute(r.Context(), domain.Position{
		TripID: id, RecordedAt: input.RecordedAt,
		Coordinates: domain.Coordinates{Latitude: input.Coordinates.Latitude, Longitude: input.Coordinates.Longitude},
	})
	if err != nil {
		response.Error(w, r, err)
		return
	}
	response.JSON(w, r, http.StatusCreated, response.JSONType, response.Position(position))
}
