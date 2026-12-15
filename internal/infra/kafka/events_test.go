package kafka

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/model"
)

type completedPayload struct {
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

func TestCompletedRecord(t *testing.T) {
	finished := time.Date(2026, 8, 24, 12, 18, 0, 0, time.FixedZone("MSK", 3*3600))
	trip := domain.Trip{
		Id: uuid.New(), DriverId: uuid.New(), UserId: uuid.New(), Price: 1450,
		StartedAt: finished.Add(-18 * time.Minute), FinishedAt: &finished,
	}
	const topic = "trip.events.v1"
	stored, err := model.NewTripCompleted(trip)
	if err != nil {
		t.Fatal(err)
	}
	record := eventRecord(topic, stored)
	var event completedPayload
	if err := json.Unmarshal(record.Value, &event); err != nil {
		t.Fatal(err)
	}
	header := headers{record}
	if record.Topic != topic || string(record.Key) != trip.Id.String() || event.TripID != trip.Id ||
		event.DriverID != trip.DriverId || event.UserID != trip.UserId || event.Price != trip.Price ||
		event.EventID == uuid.Nil || header.Get("event_id") != event.EventID.String() ||
		header.Get("event_type") != model.TripCompleted || event.EventType != model.TripCompleted ||
		header.Get("content-type") != "application/json" {
		t.Fatalf("incorrect record: %+v, event: %+v", record, event)
	}
	if !event.FinishedAt.Equal(finished) || !event.StartedAt.Equal(trip.StartedAt) ||
		event.OccurredAt.IsZero() || event.FinishedAt.Location() != time.UTC {
		t.Fatalf("incorrect event times: %+v", event)
	}
}
