package config

import (
	"fmt"
	"time"

	"github.com/caarlos0/env/v11"
	"github.com/go-playground/validator/v10"

	"github.com/Penlk/avito-labs/internal/infra/retry"
)

type Config struct {
	ServiceName  string `env:"OTEL_SERVICE_NAME,notEmpty"`
	OTLPProtocol string `env:"OTEL_EXPORTER_OTLP_PROTOCOL,notEmpty" validate:"oneof=grpc http/protobuf"`
	OTLPEndpoint string `env:"OTEL_EXPORTER_OTLP_ENDPOINT,notEmpty"`

	HttpAddr        string        `env:"HTTP_ADDR,notEmpty"`
	GRPCAddr        string        `env:"GRPC_ADDR,notEmpty"`
	LogLevel        string        `env:"LOG_LEVEL,notEmpty"`
	ShutdownTimeout time.Duration `env:"SHUTDOWN_TIMEOUT,notEmpty" validate:"gt=0"`

	HTTPReadTimeout       time.Duration `env:"HTTP_READ_TIMEOUT,notEmpty" validate:"gt=0"`
	HTTPReadHeaderTimeout time.Duration `env:"HTTP_READ_HEADER_TIMEOUT,notEmpty" validate:"gt=0"`
	HTTPWriteTimeout      time.Duration `env:"HTTP_WRITE_TIMEOUT,notEmpty" validate:"gt=0"`
	HTTPIdleTimeout       time.Duration `env:"HTTP_IDLE_TIMEOUT,notEmpty" validate:"gt=0"`

	DatabaseUrl             string        `env:"DATABASE_URL,notEmpty"`
	DatabaseMaxConns        int32         `env:"DATABASE_MAX_CONNS,notEmpty"`
	DatabaseMinConns        int32         `env:"DATABASE_MIN_CONNS,notEmpty"`
	DatabaseMaxConnLifetime time.Duration `env:"DATABASE_MAX_CONN_LIFETIME,notEmpty" validate:"gt=0"`
	DatabaseConnectTimeout  time.Duration `env:"DATABASE_CONNECT_TIMEOUT,notEmpty" validate:"gt=0"`
	DatabaseQueryTimeout    time.Duration `env:"DATABASE_QUERY_TIMEOUT,notEmpty" validate:"gt=0"`

	PositionCheckInterval time.Duration `env:"POSITION_CHECK_INTERVAL" envDefault:"30s" validate:"gt=0"`
	PositionStaleAfter    time.Duration `env:"POSITION_STALE_AFTER" envDefault:"60s" validate:"gt=0"`
	PositionQueueSize     int           `env:"POSITION_QUEUE_SIZE" envDefault:"100" validate:"gt=0"`
	PositionWorkers       int           `env:"POSITION_WORKERS" envDefault:"4" validate:"gt=0"`
	PushGRPCAddr          string        `env:"PUSH_GRPC_ADDR,notEmpty" validate:"hostname_port"`
	PushRequestTimeout    time.Duration `env:"PUSH_REQUEST_TIMEOUT" envDefault:"1s" validate:"gt=0"`
	PushRateLimitRPS      int           `env:"PUSH_RATE_LIMIT_RPS" envDefault:"10" validate:"gt=0"`
	PushRateLimitBurst    int           `env:"PUSH_RATE_LIMIT_BURST" envDefault:"4" validate:"gt=0"`
	PushRetry             RetryConfig   `envPrefix:"PUSH_"`
	BrokerRetry           RetryConfig   `envPrefix:"BROKER_"`

	BrokerBrokers            []string      `env:"BROKER_BROKERS,notEmpty" envSeparator:"," validate:"min=1,dive,hostname_port"`
	TripEventsTopic          string        `env:"TRIP_EVENTS_TOPIC,notEmpty"`
	BrokerPublishTimeout     time.Duration `env:"BROKER_PUBLISH_TIMEOUT" envDefault:"1s" validate:"gt=0"`
	TripCommandsTopic        string        `env:"TRIP_COMMANDS_TOPIC,notEmpty"`
	ConsumerGroup            string        `env:"CONSUMER_GROUP,notEmpty"`
	ConsumerMaxPollRecords   int           `env:"CONSUMER_MAX_POLL_RECORDS" envDefault:"100" validate:"gt=0"`
	BrokerCommitTimeout      time.Duration `env:"BROKER_COMMIT_TIMEOUT" envDefault:"5s" validate:"gt=0"`
	ConsumerWorkers          int           `env:"CONSUMER_WORKERS" envDefault:"4" validate:"gt=0"`
	ConsumerBatchTimeout     time.Duration `env:"CONSUMER_BATCH_TIMEOUT" envDefault:"30s" validate:"gt=0,ltfield=ConsumerRebalanceTimeout"`
	ConsumerRebalanceTimeout time.Duration `env:"CONSUMER_REBALANCE_TIMEOUT" envDefault:"60s" validate:"gt=0"`
	TripCommandsDLQTopic     string        `env:"TRIP_COMMANDS_DLQ_TOPIC,notEmpty"`
	ConsumerFetchRetryDelay  time.Duration `env:"CONSUMER_FETCH_RETRY_DELAY" envDefault:"250ms" validate:"gt=0"`
	BrokerLagTimeout         time.Duration `env:"BROKER_LAG_TIMEOUT" envDefault:"1s" validate:"gt=0"`
	OutboxPollInterval       time.Duration `env:"OUTBOX_POLL_INTERVAL" envDefault:"1s" validate:"gt=0"`
	OutboxBatchSize          int           `env:"OUTBOX_BATCH_SIZE" envDefault:"100" validate:"gt=0"`
	OutboxBatchTimeout       time.Duration `env:"OUTBOX_BATCH_TIMEOUT" envDefault:"2m" validate:"gt=0"`
}

type RetryConfig struct {
	MaxAttempts int           `env:"RETRY_MAX_ATTEMPTS" envDefault:"3" validate:"gt=0"`
	Initial     time.Duration `env:"BACKOFF_INITIAL" envDefault:"100ms" validate:"gt=0"`
	Max         time.Duration `env:"BACKOFF_MAX" envDefault:"2s" validate:"gtefield=Initial"`
	Multiplier  float64       `env:"BACKOFF_MULTIPLIER" envDefault:"2.0" validate:"gte=1"`
	Jitter      float64       `env:"BACKOFF_JITTER" envDefault:"0.2" validate:"gte=0,lte=1"`
}

func (c RetryConfig) Policy() (*retry.Policy, error) {
	return retry.New(retry.Config{
		MaxAttempts: c.MaxAttempts, Initial: c.Initial, Max: c.Max,
		Multiplier: c.Multiplier, Jitter: c.Jitter,
	})
}

func NewConfig() (*Config, error) {
	cfg := &Config{}
	if err := env.Parse(cfg); err != nil {
		return nil, err
	}

	if err := validator.New().Struct(cfg); err != nil {
		return nil, err
	}
	if _, err := cfg.PushRetry.Policy(); err != nil {
		return nil, fmt.Errorf("PUSH retry: %w", err)
	}
	if _, err := cfg.BrokerRetry.Policy(); err != nil {
		return nil, fmt.Errorf("BROKER retry: %w", err)
	}
	return cfg, nil
}
