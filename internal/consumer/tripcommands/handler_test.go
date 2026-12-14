package tripcommands

import (
	"context"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func newTestHandler(t *testing.T) (handler, *MocktripCreator, *Mockpublisher) {
	t.Helper()
	ctrl := gomock.NewController(t)
	creator := NewMocktripCreator(ctrl)
	pub := NewMockpublisher(ctrl)
	total, err := noop.NewMeterProvider().Meter("test").Int64Counter("test.commands")
	if err != nil {
		t.Fatal(err)
	}
	return handler{
		creator: creator, publisher: pub, topic: "trip.commands.v1.dlq",
		tracer: tracenoop.NewTracerProvider().Tracer("test"),
		logger: slog.New(slog.DiscardHandler), total: total,
	}, creator, pub
}

func commandBody(id, user, driver uuid.UUID) []byte {
	return fmt.Appendf(nil, `{"command_id":%q,"user_id":%q,"driver_id":%q,"price":0,
		"start_point":{"latitude":0,"longitude":0},"end_point":{"latitude":0,"longitude":0},
		"issued_at":"2026-08-24T12:00:00Z","future_field":true}`, id, user, driver)
}

func TestCommandDLQThenGoodCommand(t *testing.T) {
	h, creator, pub := newTestHandler(t)
	commandID := uuid.New()
	user := uuid.New()
	driver := uuid.New()
	bad := &kgo.Record{
		Topic: "trip.commands.v1", Key: []byte(driver.String()), Value: []byte("{bad"),
		Partition: 3, Offset: 9, Headers: []kgo.RecordHeader{{Key: "test-header", Value: []byte("kept")}},
	}

	pub.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, record *kgo.Record) error {
		if record.Topic != h.topic || string(record.Key) != string(bad.Key) || string(record.Value) != string(bad.Value) {
			t.Fatalf("DLQ did not preserve original message: %+v", record)
		}
		headers := make(map[string]string)
		for _, header := range record.Headers {
			headers[header.Key] = string(header.Value)
		}
		if headers["dlq.reason"] != "invalid_json" || headers["dlq.error"] == "" ||
			headers["dlq.original_topic"] != bad.Topic || headers["dlq.original_partition"] != "3" ||
			headers["dlq.original_offset"] != "9" || headers["test-header"] != "kept" {
			t.Fatalf("incorrect DLQ headers: %v", headers)
		}
		if _, err := time.Parse(time.RFC3339Nano, headers["dlq.occurred_at"]); err != nil {
			t.Fatal(err)
		}
		return nil
	})
	data := domain.TripData{UserId: user, DriverId: driver}
	gomock.InOrder(
		creator.EXPECT().ExecuteCommand(gomock.Any(), commandID, data).Return(false, nil),
		creator.EXPECT().ExecuteCommand(gomock.Any(), commandID, data).Return(true, nil),
	)
	valid := &kgo.Record{Topic: bad.Topic, Partition: bad.Partition, Offset: 10, Value: commandBody(commandID, user, driver)}
	c := &Consumer{handler: h}
	batch := &partitionBatch{records: []*kgo.Record{bad, valid, valid}}
	c.processPartition(t.Context(), t.Context(), batch)
	if batch.handled != len(batch.records) {
		t.Fatalf("processed %d out of %d", batch.handled, len(batch.records))
	}
}
