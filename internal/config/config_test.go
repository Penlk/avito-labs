package config_test

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Penlk/avito-labs/internal/config"
)

func TestWorkerConfig(t *testing.T) {
	const (
		jitterEnv = "PUSH_BACKOFF_JITTER"
		rpsEnv    = "PUSH_RATE_LIMIT_RPS"
		burstEnv  = "PUSH_RATE_LIMIT_BURST"
	)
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
	t.Setenv(rpsEnv, "")
	t.Setenv(burstEnv, "")
	cfg, err := config.NewConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.PositionWorkers != 4 || cfg.PushRequestTimeout != time.Second {
		t.Fatal("unexpected worker defaults")
	}
	if cfg.PushRateLimitRPS != 10 || cfg.PushRateLimitBurst != 4 {
		t.Fatal("unexpected rate limit defaults")
	}
	t.Setenv(rpsEnv, "7")
	t.Setenv(burstEnv, "2")
	cfg, err = config.NewConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.PushRateLimitRPS != 7 || cfg.PushRateLimitBurst != 2 {
		t.Fatal("rate limit overrides were ignored")
	}
	for _, test := range []struct{ key, value string }{
		{"POSITION_WORKERS", "0"},
		{"PUSH_REQUEST_TIMEOUT", "0s"},
		{rpsEnv, "0"},
		{rpsEnv, "-1"},
		{burstEnv, "0"},
		{burstEnv, "-1"},
		{"PUSH_GRPC_ADDR", "http://localhost:9095"},
		{"PUSH_GRPC_ADDR", ""},
		{"GRPC_ADDR", ""},
		{"PUSH_RETRY_MAX_ATTEMPTS", "0"},
		{"PUSH_BACKOFF_INITIAL", "0s"},
		{"PUSH_BACKOFF_MAX", "1ms"},
		{"PUSH_BACKOFF_MULTIPLIER", "0.5"},
		{"PUSH_BACKOFF_MULTIPLIER", "+Inf"},
		{jitterEnv, "NaN"},
		{jitterEnv, "1.1"},
		{jitterEnv, "-0.1"},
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
	const commitTimeoutEnv = "BROKER_COMMIT_TIMEOUT"
	const pollLimitEnv = "CONSUMER_MAX_POLL_RECORDS"
	const batchTimeoutEnv = "CONSUMER_BATCH_TIMEOUT"
	const rebalanceTimeoutEnv = "CONSUMER_REBALANCE_TIMEOUT"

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
	t.Setenv(commitTimeoutEnv, "")
	t.Setenv(pollLimitEnv, "")
	t.Setenv("CONSUMER_WORKERS", "")
	t.Setenv(batchTimeoutEnv, "")
	t.Setenv(rebalanceTimeoutEnv, "")
	t.Setenv("CONSUMER_FETCH_RETRY_DELAY", "")
	t.Setenv("BROKER_LAG_TIMEOUT", "")
	cfg, err := config.NewConfig()
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.BrokerBrokers) != 2 || cfg.BrokerBrokers[1] != "127.0.0.1:19093" ||
		cfg.BrokerPublishTimeout != time.Second || cfg.TripEventsTopic != "trip.events.v1" {
		t.Fatalf("unexpected broker config: brokers=%v timeout=%v topic=%s",
			cfg.BrokerBrokers, cfg.BrokerPublishTimeout, cfg.TripEventsTopic)
	}
	if cfg.TripCommandsTopic != "trip.commands.v1" || cfg.ConsumerGroup != "trip-service" ||
		cfg.ConsumerMaxPollRecords != 100 || cfg.BrokerCommitTimeout != 5*time.Second || cfg.ConsumerWorkers != 4 ||
		cfg.ConsumerBatchTimeout != 30*time.Second || cfg.ConsumerRebalanceTimeout != time.Minute {
		t.Fatal("unexpected consumer configuration or defaults")
	}
	if cfg.TripCommandsDLQTopic != "trip.commands.v1.dlq" || cfg.ConsumerFetchRetryDelay != 250*time.Millisecond ||
		cfg.BrokerLagTimeout != time.Second {
		t.Fatal("unexpected DLQ or broker observation defaults")
	}
	for _, tt := range []struct{ key, value string }{
		{brokersEnv, ""},
		{brokersEnv, "localhost:19092,"},
		{brokersEnv, "http://localhost:19092"},
		{brokersEnv, "localhost:70000"},
		{"TRIP_EVENTS_TOPIC", ""},
		{"TRIP_COMMANDS_TOPIC", ""},
		{"CONSUMER_GROUP", ""},
		{pollLimitEnv, "0"},
		{pollLimitEnv, "-1"},
		{commitTimeoutEnv, "0s"},
		{commitTimeoutEnv, "-1s"},
		{"CONSUMER_WORKERS", "0"},
		{"CONSUMER_WORKERS", "-1"},
		{"TRIP_COMMANDS_DLQ_TOPIC", ""},
		{"CONSUMER_FETCH_RETRY_DELAY", "0s"},
		{"BROKER_LAG_TIMEOUT", "0s"},
		{batchTimeoutEnv, "0s"},
		{batchTimeoutEnv, "60s"},
		{batchTimeoutEnv, "61s"},
		{rebalanceTimeoutEnv, "0s"},
		{rebalanceTimeoutEnv, "30s"},
		{publishTimeoutEnv, "0s"},
		{publishTimeoutEnv, "-1s"},
		{"BROKER_RETRY_MAX_ATTEMPTS", "0"},
		{"BROKER_BACKOFF_INITIAL", "0s"},
		{"BROKER_BACKOFF_MAX", "1ms"},
		{"BROKER_BACKOFF_MULTIPLIER", "0.5"},
		{"BROKER_BACKOFF_JITTER", "1.1"},
		{"OUTBOX_POLL_INTERVAL", "0s"},
		{"OUTBOX_BATCH_SIZE", "0"},
		{"OUTBOX_BATCH_TIMEOUT", "0s"},
	} {
		t.Run(tt.key+"="+tt.value, func(t *testing.T) {
			t.Setenv(tt.key, tt.value)
			if _, err := config.NewConfig(); err == nil {
				t.Fatal("invalid broker config was accepted")
			}
		})
	}
}
