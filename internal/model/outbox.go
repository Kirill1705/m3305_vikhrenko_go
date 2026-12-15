package model

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
)

const TripCompleted = "trip.completed"

type OutboxEvent struct {
	ID          uuid.UUID
	AggregateID uuid.UUID
	Type        string
	Payload     []byte
	Attempts    int
}

type completedEvent struct {
	EventID    uuid.UUID `json:"event_id"`
	EventType  string    `json:"event_type"`
	TripID     uuid.UUID `json:"trip_id"`
	UserID     uuid.UUID `json:"user_id"`
	DriverID   uuid.UUID `json:"driver_id"`
	Price      int64     `json:"price"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	OccurredAt time.Time `json:"occurred_at"`
}

func NewTripCompleted(trip domain.Trip) (OutboxEvent, error) {
	id, err := uuid.NewRandom()
	if err != nil {
		return OutboxEvent{}, fmt.Errorf("generate event ID: %w", err)
	}
	body, err := json.Marshal(completedEvent{
		EventID: id, EventType: TripCompleted, TripID: trip.Id, UserID: trip.UserId, DriverID: trip.DriverId,
		Price: trip.Price, StartedAt: trip.StartedAt.UTC(), FinishedAt: trip.FinishedAt.UTC(),
		OccurredAt: trip.FinishedAt.UTC(),
	})
	if err != nil {
		return OutboxEvent{}, fmt.Errorf("encode trip completed event: %w", err)
	}
	return OutboxEvent{ID: id, AggregateID: trip.Id, Type: TripCompleted, Payload: body}, nil
}
