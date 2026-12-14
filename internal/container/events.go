package container

import (
	"context"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/infra/kafka"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/infra/telemetry"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/subscriptions"
)

type tripEvents struct {
	signals *telemetry.Telemetry
	kafka   *kafka.Events
	watch   *subscriptions.Positions
}

func (events tripEvents) Completed(ctx context.Context, trip domain.Trip) {
	events.watch.Finish(trip.Id)
	events.signals.Completed(ctx, trip.Id)
	events.kafka.TripCompleted(ctx, trip)
}

func (events tripEvents) PositionSaved(ctx context.Context, position domain.Position) {
	events.watch.Publish(position)
	events.signals.PositionSaved(ctx, position.TripID)
}
