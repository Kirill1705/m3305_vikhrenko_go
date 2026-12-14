package config

import (
	"fmt"
	"net"
	"strings"
	"time"
)

type Messaging struct {
	Brokers       []string
	EventsTopic   string
	CommandsTopic string
	DLQTopic      string
	Group         string
	Timeout       time.Duration
}

func loadMessaging() (Messaging, error) {
	var cfg Messaging
	brokers, err := required("BROKER_BROKERS")
	if err != nil {
		return cfg, err
	}
	for _, broker := range strings.Split(brokers, ",") {
		broker = strings.TrimSpace(broker)
		if _, _, err := net.SplitHostPort(broker); err != nil {
			return cfg, fmt.Errorf("BROKER_BROKERS must contain comma-separated host:port addresses")
		}
		cfg.Brokers = append(cfg.Brokers, broker)
	}
	for _, setting := range []struct {
		name  string
		value *string
	}{
		{"TRIP_EVENTS_TOPIC", &cfg.EventsTopic},
		{"TRIP_COMMANDS_TOPIC", &cfg.CommandsTopic},
		{"TRIP_COMMANDS_DLQ_TOPIC", &cfg.DLQTopic},
		{"CONSUMER_GROUP", &cfg.Group},
	} {
		value, err := required(setting.name)
		if err != nil {
			return cfg, err
		}
		*setting.value = value
	}
	if cfg.CommandsTopic == cfg.DLQTopic || cfg.CommandsTopic == cfg.EventsTopic || cfg.EventsTopic == cfg.DLQTopic {
		return cfg, fmt.Errorf("broker topics must be distinct")
	}
	cfg.Timeout, err = positiveDuration("BROKER_TIMEOUT")
	return cfg, err
}
