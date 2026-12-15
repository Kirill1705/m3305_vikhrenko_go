package config

import (
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/Kirill1705/m3305_vikhrenko_go/internal/infra/retry"
)

type Resilience struct {
	Backoff               retry.Backoff
	PushAttemptTimeout    time.Duration
	BrokerAttemptTimeout  time.Duration
	PushRPS               float64
	PushBurst             int
	BreakerFailures       int
	BreakerOpenFor        time.Duration
	BreakerProbeSuccesses int
}

func loadResilience() (Resilience, error) {
	var cfg Resilience
	for _, setting := range []struct {
		name   string
		target *time.Duration
	}{
		{"PUSH_BACKOFF_INITIAL", &cfg.Backoff.Initial},
		{"PUSH_BACKOFF_MAX", &cfg.Backoff.Max},
		{"PUSH_ATTEMPT_TIMEOUT", &cfg.PushAttemptTimeout},
		{"BROKER_ATTEMPT_TIMEOUT", &cfg.BrokerAttemptTimeout},
		{"PUSH_BREAKER_OPEN_FOR", &cfg.BreakerOpenFor},
	} {
		value, err := positiveDuration(setting.name)
		if err != nil {
			return cfg, err
		}
		*setting.target = value
	}
	if cfg.Backoff.Initial > cfg.Backoff.Max {
		return cfg, fmt.Errorf("PUSH_BACKOFF_INITIAL must not exceed PUSH_BACKOFF_MAX")
	}
	for _, setting := range []struct {
		name   string
		target *int
	}{
		{"PUSH_RETRY_MAX_ATTEMPTS", &cfg.Backoff.MaxAttempts},
		{"PUSH_RATE_LIMIT_BURST", &cfg.PushBurst},
		{"PUSH_BREAKER_FAILURES", &cfg.BreakerFailures},
		{"PUSH_BREAKER_PROBE_SUCCESSES", &cfg.BreakerProbeSuccesses},
	} {
		value, err := integer(setting.name, strconv.IntSize, 1)
		if err != nil {
			return cfg, err
		}
		*setting.target = int(value)
	}
	for _, setting := range []struct {
		name    string
		minimum float64
		maximum float64
		target  *float64
	}{
		{"PUSH_BACKOFF_MULTIPLIER", 1, math.MaxFloat64, &cfg.Backoff.Multiplier},
		{"PUSH_BACKOFF_JITTER", 0, 1, &cfg.Backoff.Jitter},
		{"PUSH_RATE_LIMIT_RPS", math.SmallestNonzeroFloat64, math.MaxFloat64, &cfg.PushRPS},
	} {
		value, err := decimal(setting.name, setting.minimum, setting.maximum)
		if err != nil {
			return cfg, err
		}
		*setting.target = value
	}
	return cfg, nil
}

func decimal(name string, minimum, maximum float64) (float64, error) {
	raw, err := required(name)
	if err != nil {
		return 0, err
	}
	value, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(value) || value < minimum || value > maximum {
		return 0, fmt.Errorf("%s must be a number in [%g, %g]", name, minimum, maximum)
	}
	return value, nil
}
