package config

import (
	"strconv"
	"time"
)

type Outbox struct {
	PollInterval time.Duration
	BatchSize    int
}

func loadOutbox() (Outbox, error) {
	interval, err := positiveDuration("OUTBOX_POLL_INTERVAL")
	if err != nil {
		return Outbox{}, err
	}
	batchSize, err := integer("OUTBOX_BATCH_SIZE", strconv.IntSize, 1)
	if err != nil {
		return Outbox{}, err
	}
	return Outbox{PollInterval: interval, BatchSize: int(batchSize)}, nil
}
