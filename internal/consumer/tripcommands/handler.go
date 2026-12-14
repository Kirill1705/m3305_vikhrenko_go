package tripcommands

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/infra/kafka"
)

const (
	resultOK        = "ok"
	resultDuplicate = "duplicate"
	resultDLQ       = "dlq"
)

type handler struct {
	creator   tripCreator
	publisher publisher
	topic     string
	logger    *slog.Logger
	tracer    trace.Tracer
	total     metric.Int64Counter
}

type point struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
}

type command struct {
	ID       uuid.UUID `json:"command_id"`
	UserID   uuid.UUID `json:"user_id"`
	DriverID uuid.UUID `json:"driver_id"`
	Start    point     `json:"start_point"`
	End      point     `json:"end_point"`
	Price    *int64    `json:"price"`
	IssuedAt time.Time `json:"issued_at"`
}

func (cmd command) trip() (domain.TripData, error) {
	if cmd.ID == uuid.Nil || cmd.IssuedAt.IsZero() {
		return domain.TripData{}, errors.New("command_id and issued_at are required")
	}
	if cmd.Start.Latitude == nil || cmd.Start.Longitude == nil || cmd.End.Latitude == nil || cmd.End.Longitude == nil || cmd.Price == nil {
		return domain.TripData{}, errors.New("both coordinates of each point and price are required")
	}
	return domain.TripData{
		UserId: cmd.UserID, DriverId: cmd.DriverID, Price: *cmd.Price,
		StartPoint: domain.Coordinates{Latitude: *cmd.Start.Latitude, Longitude: *cmd.Start.Longitude},
		EndPoint:   domain.Coordinates{Latitude: *cmd.End.Latitude, Longitude: *cmd.End.Longitude},
	}, nil
}

func (h *handler) handle(ctx context.Context, record *kgo.Record) error {
	ctx, span := h.tracer.Start(kafka.Extract(ctx, record), "consume", trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attribute.String("messaging.destination.name", record.Topic)))
	defer span.End()
	result, reason, err := h.execute(ctx, record.Value)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, reason)
		if publishErr := h.deadLetter(ctx, record, reason, err); publishErr != nil {
			return publishErr
		}
		result = resultDLQ
	}
	h.total.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
	return nil
}

func (h *handler) execute(ctx context.Context, value []byte) (string, string, error) {
	var command command
	if err := json.Unmarshal(value, &command); err != nil {
		return "", "invalid_json", fmt.Errorf("decode create trip command: %w", err)
	}
	data, err := command.trip()
	if err != nil {
		return "", "invalid_command", err
	}
	duplicate, err := h.creator.ExecuteCommand(ctx, command.ID, data)
	if err != nil {
		var validation *domain.ValidationError
		if errors.As(err, &validation) {
			return "", "invalid_command", err
		}
		if errors.Is(err, domain.ErrDriverBusy) {
			return "", "driver_busy", err
		}
		return "", "processing_error", err
	}
	if duplicate {
		return resultDuplicate, "", nil
	}
	return resultOK, "", nil
}

func (h *handler) deadLetter(ctx context.Context, original *kgo.Record, reason string, cause error) error {
	record := &kgo.Record{Topic: h.topic, Key: original.Key, Value: original.Value}
	for _, header := range original.Headers {
		switch header.Key {
		case "dlq.reason", "dlq.error", "dlq.original_topic", "dlq.original_partition", "dlq.original_offset", "dlq.occurred_at":
		default:
			record.Headers = append(record.Headers, header)
		}
	}
	record.Headers = append(record.Headers,
		kgo.RecordHeader{Key: "dlq.reason", Value: []byte(reason)},
		kgo.RecordHeader{Key: "dlq.error", Value: []byte(cause.Error())},
		kgo.RecordHeader{Key: "dlq.original_topic", Value: []byte(original.Topic)},
		kgo.RecordHeader{Key: "dlq.original_partition", Value: strconv.AppendInt(nil, int64(original.Partition), 10)},
		kgo.RecordHeader{Key: "dlq.original_offset", Value: strconv.AppendInt(nil, original.Offset, 10)},
		kgo.RecordHeader{Key: "dlq.occurred_at", Value: []byte(time.Now().UTC().Format(time.RFC3339Nano))},
	)
	if err := h.publisher.Publish(ctx, record); err != nil {
		return fmt.Errorf("send command to DLQ: %w", err)
	}
	h.logger.ErrorContext(ctx, "command sent to DLQ", "reason", reason,
		"topic", original.Topic, "partition", original.Partition, "offset", original.Offset)
	return nil
}
