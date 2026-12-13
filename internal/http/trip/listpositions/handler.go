package listpositions

import (
	"net/http"

	"github.com/Kirill1705/m3305_vikhrenko_go/api"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/http/response"
)

type Handler struct{ usecase usecase }

func New(usecase usecase) *Handler { return &Handler{usecase: usecase} }

func (h *Handler) Handle(w http.ResponseWriter, r *http.Request, id api.TripId) {
	positions, err := h.usecase.Execute(r.Context(), id)
	if err != nil {
		response.Error(w, r, err)
		return
	}
	result := make([]api.TripPosition, 0, len(positions))
	for _, position := range positions {
		result = append(result, response.Position(position))
	}
	response.JSON(w, r, http.StatusOK, response.JSONType, api.TripPositionsResponse{Positions: result})
}
