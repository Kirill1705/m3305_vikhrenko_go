package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
)

const tripCompleted = "trip.completed"

type Events struct {
	publisher *Publisher
	topic     string
	logger    *slog.Logger
	total     metric.Int64Counter
}

func NewEvents(publisher *Publisher, topic string, logger *slog.Logger, meter metric.Meter) (*Events, error) {
	total, err := meter.Int64Counter("tripgo.events.published")
	if err != nil {
		return nil, fmt.Errorf("create published events counter: %w", err)
	}
	return &Events{publisher: publisher, topic: topic, logger: logger, total: total}, nil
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

func completedRecord(topic string, trip domain.Trip) (*kgo.Record, error) {
	id, err := uuid.NewRandom()
	if err != nil {
		return nil, fmt.Errorf("generate event ID: %w", err)
	}
	body, err := json.Marshal(completedEvent{
		EventID: id, EventType: tripCompleted, TripID: trip.Id, UserID: trip.UserId, DriverID: trip.DriverId,
		Price: trip.Price, StartedAt: trip.StartedAt.UTC(), FinishedAt: trip.FinishedAt.UTC(), OccurredAt: time.Now().UTC(),
	})
	if err != nil {
		return nil, fmt.Errorf("encode trip completed event: %w", err)
	}
	return &kgo.Record{
		Topic: topic, Key: []byte(trip.Id.String()), Value: body,
		Headers: []kgo.RecordHeader{
			{Key: "event_type", Value: []byte(tripCompleted)},
			{Key: "event_id", Value: []byte(id.String())},
			{Key: "content-type", Value: []byte("application/json")},
		},
	}, nil
}

func (events *Events) TripCompleted(ctx context.Context, trip domain.Trip) {
	record, err := completedRecord(events.topic, trip)
	if err == nil {
		err = events.publisher.Publish(context.WithoutCancel(ctx), record)
	}
	result := "ok"
	if err != nil {
		result = "error"
		events.logger.ErrorContext(ctx, "trip completion event lost", "trip_id", trip.Id, "error", err)
	}
	events.total.Add(ctx, 1, metric.WithAttributes(attribute.String("event_type", tripCompleted),
		attribute.String("result", result)))
}
