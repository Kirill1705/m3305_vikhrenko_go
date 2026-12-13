package config

import (
	"fmt"
	"net/url"
	"os"
	"strconv"
	"time"
)

type Positions struct {
	CheckInterval time.Duration
	StaleAfter    time.Duration
	BatchSize     int
	Workers       int
	QueueSize     int
	PushURL       string
	PushTimeout   time.Duration
}

func loadPositions() (Positions, error) {
	cfg := Positions{
		CheckInterval: 30 * time.Second, StaleAfter: time.Minute,
		BatchSize: 100, Workers: 4, QueueSize: 100, PushTimeout: time.Second,
	}
	for _, setting := range []struct {
		name  string
		value *time.Duration
	}{
		{"POSITION_CHECK_INTERVAL", &cfg.CheckInterval},
		{"POSITION_STALE_AFTER", &cfg.StaleAfter},
		{"PUSH_REQUEST_TIMEOUT", &cfg.PushTimeout},
	} {
		if _, exists := os.LookupEnv(setting.name); !exists {
			continue
		}
		value, err := positiveDuration(setting.name)
		if err != nil {
			return Positions{}, err
		}
		*setting.value = value
	}
	for _, setting := range []struct {
		name  string
		value *int
	}{
		{"POSITION_SCAN_BATCH_SIZE", &cfg.BatchSize},
		{"POSITION_WORKERS", &cfg.Workers},
		{"POSITION_QUEUE_SIZE", &cfg.QueueSize},
	} {
		raw, exists := os.LookupEnv(setting.name)
		if !exists {
			continue
		}
		value, err := strconv.Atoi(raw)
		if err != nil || value <= 0 {
			return Positions{}, fmt.Errorf("%s must be a positive integer", setting.name)
		}
		*setting.value = value
	}
	pushURL, err := required("PUSH_HTTP_URL")
	if err != nil {
		return Positions{}, err
	}
	endpoint, err := url.ParseRequestURI(pushURL)
	if err != nil || endpoint.Host == "" || endpoint.User != nil || endpoint.RawQuery != "" ||
		(endpoint.Scheme != "http" && endpoint.Scheme != "https") {
		return Positions{}, fmt.Errorf("PUSH_HTTP_URL must be an HTTP or HTTPS base URL")
	}
	cfg.PushURL = pushURL
	return cfg, nil
}
