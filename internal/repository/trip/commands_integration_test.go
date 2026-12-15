//go:build integration

package trip_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric/noop"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/Kirill1705/m3305_vikhrenko_go/internal/config"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/consumer/tripcommands"
	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/infra/kafka"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/infra/postgres/transaction"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/infra/retry"
	repository "github.com/Kirill1705/m3305_vikhrenko_go/internal/repository/trip"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/usecase/trip/create"
)

type tripNotifications struct{}

func (tripNotifications) Created(context.Context, uuid.UUID) {}

func TestKafkaCommandCreatesOnlyOneTrip(t *testing.T) {
	brokers := os.Getenv("BROKER_BROKERS")
	if brokers == "" {
		t.Fatal("BROKER_BROKERS is required for integration tests")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	pool := testPool(t)
	repo := repository.NewRepository(pool, 3*time.Second)
	tx := transaction.NewTransactionManager(pool, 3*time.Second)
	creator := create.New(repo, tx, tripNotifications{}, time.Hour)
	suffix := uuid.New().String()
	cfg := config.Messaging{
		Brokers: strings.Split(brokers, ","), CommandsTopic: "test.commands." + suffix,
		DLQTopic: "test.dlq." + suffix, Group: "test.group." + suffix, Timeout: 3 * time.Second,
	}

	client, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	admin := kadm.NewClient(client)
	topics, err := admin.CreateTopics(ctx, 2, 1, nil, cfg.CommandsTopic, cfg.DLQTopic)
	if err != nil || topics.Error() != nil {
		t.Fatalf("create test topics: %v %v", topics, err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.DeleteGroups(cleanup, cfg.Group); err != nil {
			t.Error(err)
		}
		if _, err := admin.DeleteTopics(cleanup, cfg.CommandsTopic, cfg.DLQTopic); err != nil {
			t.Error(err)
		}
	})

	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	t.Cleanup(func() {
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	tracer := provider.Tracer("test")
	meter := noop.NewMeterProvider().Meter("test")
	logger := slog.New(slog.DiscardHandler)
	writer, err := kafka.NewPublisher(cfg, config.Resilience{
		Backoff: retry.Backoff{MaxAttempts: 1}, BrokerAttemptTimeout: cfg.Timeout,
	}, tracer, meter, logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(writer.Close)
	consumer, err := tripcommands.New(cfg, creator, writer, logger, tracer, meter)
	if err != nil {
		t.Fatal(err)
	}
	consumer.Start(ctx)
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		if err := consumer.Stop(stopCtx); err != nil {
			t.Error(err)
		}
	}()

	id := uuid.New()
	driver := uuid.New()
	user := uuid.New()
	bad := []byte("{invalid")
	body := fmt.Appendf(nil, `{"command_id":%q,"user_id":%q,"driver_id":%q,"price":10,
		"start_point":{"latitude":0,"longitude":0},"end_point":{"latitude":0,"longitude":0},
		"issued_at":"2026-08-24T12:00:00Z"}`, id, user, driver)
	var tail *kgo.Record
	for _, payload := range [][]byte{bad, body, body} {
		tail = &kgo.Record{Topic: cfg.CommandsTopic, Key: []byte(driver.String()), Value: payload}
		if err := writer.Publish(ctx, tail); err != nil {
			t.Fatal(err)
		}
	}
	waitForCommit(t, ctx, admin, cfg.Group, tail)

	var tripID uuid.UUID
	err = pool.QueryRow(ctx, "SELECT trip_id FROM processed_commands WHERE command_id=$1", id).Scan(&tripID)
	if err != nil {
		t.Fatal(err)
	}
	trip, err := repo.Get(ctx, tripID)
	if err != nil || trip.DriverId != driver || trip.UserId != user {
		t.Fatalf("command did not create its trip: %+v (%v)", trip, err)
	}
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM trips").Scan(&count); err != nil || count != 1 {
		t.Fatalf("duplicate created another trip: %d (%v)", count, err)
	}

	checkCommandTrace(t, exporter)
	checkDeadLetter(t, ctx, cfg, bad)
	conflictingID := uuid.New()
	_, err = creator.ExecuteCommand(ctx, conflictingID, domain.TripData{UserId: user, DriverId: driver})
	if !errors.Is(err, domain.ErrDriverBusy) {
		t.Fatalf("expected driver busy: %v", err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM processed_commands WHERE command_id=$1", conflictingID).Scan(&count); err != nil || count != 0 {
		t.Fatalf("failed creation left a command registered: %d (%v)", count, err)
	}
}

func waitForCommit(t *testing.T, ctx context.Context, admin *kadm.Client, group string, tail *kgo.Record) {
	t.Helper()
	ticks := time.NewTicker(100 * time.Millisecond)
	defer ticks.Stop()
	for {
		offsets, err := admin.FetchOffsets(ctx, group)
		if offset, found := offsets[tail.Topic][tail.Partition]; err == nil && found && offset.At == tail.Offset+1 {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("Kafka offset not committed: %v", ctx.Err())
		case <-ticks.C:
		}
	}
}

func checkDeadLetter(t *testing.T, ctx context.Context, cfg config.Messaging, payload []byte) {
	t.Helper()
	reader, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.ConsumeTopics(cfg.DLQTopic))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	fetches := reader.PollRecords(ctx, 2)
	records := fetches.Records()
	if len(records) != 1 || string(records[0].Value) != string(payload) {
		t.Fatalf("expected only the malformed message in DLQ, got %v (%v)", records, fetches.Errors())
	}
}

func checkCommandTrace(t *testing.T, exporter *tracetest.InMemoryExporter) {
	t.Helper()
	spans := exporter.GetSpans()
	for _, consumed := range spans {
		if consumed.Name != "consume" {
			continue
		}
		for _, published := range spans {
			if published.Name == "publish" && consumed.Parent.TraceID() == published.SpanContext.TraceID() &&
				consumed.Parent.SpanID() == published.SpanContext.SpanID() {
				return
			}
		}
	}
	t.Fatal("consume span did not continue a Kafka publish trace")
}
