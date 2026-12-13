package trip

import (
	"time"

	"github.com/google/uuid"
)

type Position struct {
	ID          int64
	TripID      uuid.UUID
	Coordinates Coordinates
	RecordedAt  time.Time
}

type StaleTrip struct {
	TripID         uuid.UUID
	DriverID       uuid.UUID
	LastActivityAt time.Time
}

type StaleCursor struct {
	LastActivityAt time.Time
	TripID         uuid.UUID
}

func (position Position) Validate(now time.Time) error {
	if err := validateCoordinates("coordinates", position.Coordinates); err != nil {
		return err
	}
	if position.RecordedAt.After(now.Add(time.Minute)) {
		return &ValidationError{Field: "recorded_at", Reason: "must be a timestamp no more than one minute in the future"}
	}
	return nil
}
