package kafka

import (
	"context"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/Kirill1705/m3305_vikhrenko_go/internal/model"
)

type Events struct {
	publisher *Publisher
	topic     string
	total     metric.Int64Counter
}

func NewEvents(publisher *Publisher, topic string, meter metric.Meter) (*Events, error) {
	total, err := meter.Int64Counter("tripgo.events.published")
	if err != nil {
		return nil, fmt.Errorf("create published events counter: %w", err)
	}
	return &Events{publisher: publisher, topic: topic, total: total}, nil
}

func eventRecord(topic string, event model.OutboxEvent) *kgo.Record {
	return &kgo.Record{
		Topic: topic, Key: []byte(event.AggregateID.String()), Value: event.Payload,
		Headers: []kgo.RecordHeader{
			{Key: "event_type", Value: []byte(event.Type)},
			{Key: "event_id", Value: []byte(event.ID.String())},
			{Key: "content-type", Value: []byte("application/json")},
		},
	}
}

func (events *Events) Publish(ctx context.Context, event model.OutboxEvent) error {
	err := events.publisher.Publish(ctx, eventRecord(events.topic, event))
	result := "ok"
	if err != nil {
		result = "error"
	}
	events.total.Add(ctx, 1, metric.WithAttributes(attribute.String("event_type", event.Type),
		attribute.String("result", result)))
	return err
}
