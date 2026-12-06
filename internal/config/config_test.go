package config_test

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Penlk/avito-labs/internal/config"
)

func TestWorkerConfig(t *testing.T) {
	example, err := os.ReadFile("../../.env.example")
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(string(example), "\n") {
		if key, value, ok := strings.Cut(line, "="); ok {
			t.Setenv(key, value)
		}
	}
	t.Setenv("POSITION_WORKERS", "")
	t.Setenv("PUSH_REQUEST_TIMEOUT", "")
	cfg, err := config.NewConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.PositionWorkers != 4 || cfg.PushRequestTimeout != time.Second {
		t.Fatal("unexpected worker defaults")
	}
	for _, test := range []struct{ key, value string }{
		{"POSITION_WORKERS", "0"},
		{"PUSH_REQUEST_TIMEOUT", "0s"},
		{"PUSH_GRPC_ADDR", "http://localhost:9095"},
		{"PUSH_GRPC_ADDR", ""},
		{"GRPC_ADDR", ""},
	} {
		t.Run(test.key+"="+test.value, func(t *testing.T) {
			t.Setenv(test.key, test.value)
			if _, err := config.NewConfig(); err == nil {
				t.Fatal("invalid worker configuration was accepted")
			}
		})
	}
}

func TestBrokerConfig(t *testing.T) {
	const brokersEnv = "BROKER_BROKERS"
	const publishTimeoutEnv = "BROKER_PUBLISH_TIMEOUT"

	example, err := os.ReadFile("../../.env.example")
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(string(example), "\n") {
		if key, value, ok := strings.Cut(line, "="); ok {
			t.Setenv(key, value)
		}
	}
	t.Setenv(brokersEnv, "localhost:19092,127.0.0.1:19093")
	t.Setenv(publishTimeoutEnv, "")
	cfg, err := config.NewConfig()
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.BrokerBrokers) != 2 || cfg.BrokerBrokers[1] != "127.0.0.1:19093" ||
		cfg.BrokerPublishTimeout != time.Second || cfg.TripEventsTopic != "trip.events.v1" {
		t.Fatalf("unexpected broker config: brokers=%v timeout=%v topic=%s",
			cfg.BrokerBrokers, cfg.BrokerPublishTimeout, cfg.TripEventsTopic)
	}
	for _, tt := range []struct{ key, value string }{
		{brokersEnv, ""},
		{brokersEnv, "localhost:19092,"},
		{brokersEnv, "http://localhost:19092"},
		{brokersEnv, "localhost:70000"},
		{"TRIP_EVENTS_TOPIC", ""},
		{publishTimeoutEnv, "0s"},
		{publishTimeoutEnv, "-1s"},
	} {
		t.Run(tt.key+"="+tt.value, func(t *testing.T) {
			t.Setenv(tt.key, tt.value)
			if _, err := config.NewConfig(); err == nil {
				t.Fatal("invalid broker config was accepted")
			}
		})
	}
}
