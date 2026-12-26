package container

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"sync"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/Penlk/avito-labs/internal/config"
	"github.com/Penlk/avito-labs/internal/consumer/tripcommands"
	"github.com/Penlk/avito-labs/internal/gateway/push"
	pushv1 "github.com/Penlk/avito-labs/internal/generated/push/v1"
	grpctransport "github.com/Penlk/avito-labs/internal/grpc"
	grpcmiddleware "github.com/Penlk/avito-labs/internal/grpc/middleware"
	transport "github.com/Penlk/avito-labs/internal/http"
	"github.com/Penlk/avito-labs/internal/http/health"
	"github.com/Penlk/avito-labs/internal/http/middleware"
	createpositionhttp "github.com/Penlk/avito-labs/internal/http/position/create"
	getpositionhttp "github.com/Penlk/avito-labs/internal/http/position/get"
	"github.com/Penlk/avito-labs/internal/http/ready"
	createhttp "github.com/Penlk/avito-labs/internal/http/trip/create"
	finishhttp "github.com/Penlk/avito-labs/internal/http/trip/finish"
	gethttp "github.com/Penlk/avito-labs/internal/http/trip/get"
	"github.com/Penlk/avito-labs/internal/infra/kafka"
	"github.com/Penlk/avito-labs/internal/infra/postgres"
	transaction "github.com/Penlk/avito-labs/internal/infra/postgres/transaction"
	"github.com/Penlk/avito-labs/internal/infra/ratelimit"
	"github.com/Penlk/avito-labs/internal/infra/telemetry"
	outboxrepo "github.com/Penlk/avito-labs/internal/repository/outbox"
	positionrepo "github.com/Penlk/avito-labs/internal/repository/position"
	commandrepo "github.com/Penlk/avito-labs/internal/repository/processedcommand"
	triprepo "github.com/Penlk/avito-labs/internal/repository/trip"
	createpositionusecase "github.com/Penlk/avito-labs/internal/usecase/position/create"
	getpositionusecase "github.com/Penlk/avito-labs/internal/usecase/position/get"
	createusecase "github.com/Penlk/avito-labs/internal/usecase/trip/create"
	finishusecase "github.com/Penlk/avito-labs/internal/usecase/trip/finish"
	getusecase "github.com/Penlk/avito-labs/internal/usecase/trip/get"
	outboxworker "github.com/Penlk/avito-labs/internal/worker/outbox"
	"github.com/Penlk/avito-labs/internal/worker/positions"
)

type Container struct {
	outboxWorker       *outboxworker.Worker
	outboxCancel       context.CancelFunc
	outboxDone         chan struct{}
	Server             *http.Server
	GRPCServer         *grpctransport.Server
	TripEvents         *kafka.Producer
	TripCommands       *kafka.Consumer
	TripCommandHandler *tripcommands.Handler
	Logger             *slog.Logger
	grpcListener       net.Listener
	pool               *pgxpool.Pool
	telemetry          *telemetry.Providers
	scannerCancel      context.CancelFunc
	scannerDone        chan struct{}
	workersCancel      context.CancelFunc
	workersDone        chan struct{}
	closePush          func()
	closeKafka         func()
	commandRunner      *tripcommands.Runner
	commandsCancel     context.CancelFunc
	commandsDone       chan struct{}
}

func New(ctx context.Context, cfg *config.Config) (*Container, error) {
	logger, err := telemetry.NewLogger(os.Stdout, cfg.LogLevel, cfg.ServiceName)
	if err != nil {
		return nil, fmt.Errorf("logger: %w", err)
	}
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) {
		logger.WarnContext(ctx, "telemetry error", "error", err)
	}))
	providers, err := telemetry.New(ctx, cfg.OTLPProtocol, cfg.ServiceName)
	if err != nil {
		return nil, err
	}
	app := &Container{Logger: logger, telemetry: providers}
	if err := app.build(ctx, cfg); err != nil {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.ShutdownTimeout)
		defer cancel()
		return nil, errors.Join(err, app.Close(cleanupCtx))
	}
	return app, nil
}

func (c *Container) build(ctx context.Context, cfg *config.Config) error {
	pushRetry, err := cfg.PushRetry.Policy()
	if err != nil {
		return fmt.Errorf("push retry policy: %w", err)
	}
	brokerRetry, err := cfg.BrokerRetry.Policy()
	if err != nil {
		return fmt.Errorf("broker retry policy: %w", err)
	}
	plConfig, err := pgxpool.ParseConfig(cfg.DatabaseUrl)
	if err != nil {
		return errors.New("invalid DATABASE_URL")
	}
	plConfig.MaxConns = cfg.DatabaseMaxConns
	plConfig.MinConns = cfg.DatabaseMinConns
	plConfig.MaxConnLifetime = cfg.DatabaseMaxConnLifetime
	plConfig.ConnConfig.ConnectTimeout = cfg.DatabaseConnectTimeout
	plConfig.ConnConfig.Tracer, err = postgres.NewTracer(c.telemetry.Traces, c.telemetry.Metrics)
	if err != nil {
		return err
	}
	c.pool, err = pgxpool.NewWithConfig(ctx, plConfig)
	if err != nil {
		return fmt.Errorf("create database pool: %w", err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, cfg.DatabaseConnectTimeout)
	defer cancel()
	if err := c.pool.Ping(pingCtx); err != nil {
		return fmt.Errorf("ping database: %w", err)
	}
	events, err := telemetry.NewEvents(c.telemetry.Metrics.Meter("tripgo/trips"), c.Logger)
	if err != nil {
		return err
	}
	httpMetrics, err := telemetry.NewHTTPMetrics(c.telemetry.Metrics.Meter("tripgo/http"))
	if err != nil {
		return err
	}
	grpcMetrics, err := telemetry.NewGRPCMetrics(c.telemetry.Metrics.Meter("tripgo/grpc"))
	if err != nil {
		return err
	}
	repository := triprepo.NewRepository(c.pool, cfg.DatabaseQueryTimeout)
	positionRepository := positionrepo.NewRepository(c.pool, cfg.DatabaseQueryTimeout)
	if err := telemetry.RegisterActiveTrips(
		c.telemetry.Metrics.Meter("tripgo/trips"), repository,
	); err != nil {
		return err
	}
	txManager := transaction.NewTxManager(c.pool, cfg.DatabaseQueryTimeout)
	queue, err := positions.NewQueue(cfg.PositionQueueSize)
	if err != nil {
		return err
	}
	broker, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.BrokerBrokers...),
		// Honor publication deadlines even when a produce request is already in flight.
		kgo.AllowIdempotentProduceCancellation(),
		// Application backoff controls retries where the protocol permits it.
		kgo.RecordRetries(0),
		kgo.UnknownTopicRetries(0),
	)
	if err != nil {
		return fmt.Errorf("create Kafka client: %w", err)
	}
	c.closeKafka = broker.Close
	kafkaMeter := c.telemetry.Metrics.Meter("tripgo/kafka")
	kafkaMetrics, err := telemetry.NewKafkaMetrics(kafkaMeter)
	if err != nil {
		return err
	}
	lag := kafka.NewLagReader(kadm.NewClient(broker), cfg.TripCommandsTopic, cfg.ConsumerGroup, cfg.BrokerLagTimeout)
	if err := telemetry.RegisterConsumerLag(kafkaMeter, lag); err != nil {
		return err
	}
	kafkaTracer := c.telemetry.Traces.Tracer("tripgo/kafka")
	observedProducer := kafka.NewRetryingProducer(
		kafka.NewObservedProducer(broker, kafkaMetrics, kafkaTracer), brokerRetry)
	c.TripEvents = kafka.NewProducer(observedProducer, cfg.TripEventsTopic, cfg.BrokerPublishTimeout)
	dlq := kafka.NewDeadLetterPublisher(observedProducer, cfg.TripCommandsDLQTopic, cfg.BrokerPublishTimeout)
	c.TripCommands, err = kafka.NewConsumer(kafka.ConsumerOptions{
		Brokers: cfg.BrokerBrokers, Topic: cfg.TripCommandsTopic, Group: cfg.ConsumerGroup,
		MaxPollRecords: cfg.ConsumerMaxPollRecords, CommitTimeout: cfg.BrokerCommitTimeout,
		RebalanceTimeout: cfg.ConsumerRebalanceTimeout,
	})
	if err != nil {
		return err
	}
	createTrip := createusecase.New(repository, repository, txManager, events)
	commands := commandrepo.NewRepository(c.pool, cfg.DatabaseQueryTimeout)
	c.TripCommandHandler = tripcommands.New(createusecase.NewCommand(createTrip, commands), kafkaMetrics)
	c.commandRunner, err = tripcommands.NewRunner(ctx, c.TripCommands, c.TripCommandHandler,
		dlq, kafkaMetrics, tripcommands.RunnerOptions{
			Workers: cfg.ConsumerWorkers, BatchTimeout: cfg.ConsumerBatchTimeout,
			FetchRetryDelay: cfg.ConsumerFetchRetryDelay,
		}, c.Logger, kafkaTracer)
	if err != nil {
		return err
	}
	getTrip := getusecase.New(repository)
	outboxRepository := outboxrepo.NewRepository(c.pool, cfg.DatabaseQueryTimeout)
	outboxMetrics, err := telemetry.NewOutboxMetrics(c.telemetry.Metrics.Meter("tripgo/outbox"), outboxRepository, events)
	if err != nil {
		return err
	}
	c.outboxWorker, err = outboxworker.New(outboxRepository, transaction.NewTxManager(c.pool, cfg.OutboxBatchTimeout),
		c.TripEvents, brokerRetry, outboxMetrics, outboxworker.Options{PollInterval: cfg.OutboxPollInterval, BatchSize: cfg.OutboxBatchSize, BatchTimeout: cfg.OutboxBatchTimeout}, c.Logger)
	if err != nil {
		return err
	}
	finishTrip := finishusecase.New(repository, repository, repository, txManager, events, queue, outboxRepository)
	createPosition := createpositionusecase.New(txManager, positionRepository, repository, queue, events)
	listPositions := getpositionusecase.New(txManager, positionRepository)
	handler := transport.NewRouter(
		createhttp.New(createTrip), gethttp.New(getTrip), finishhttp.New(finishTrip),
		createpositionhttp.New(createPosition), getpositionhttp.New(listPositions),
		health.New(), ready.New(c.pool, cfg.DatabaseQueryTimeout),
		[]func(http.Handler) http.Handler{
			middleware.Recover(c.Logger),
			middleware.Tracing(c.telemetry.Traces.Tracer("tripgo/http")),
			middleware.Logging(c.Logger),
			middleware.Metrics(httpMetrics.Duration, httpMetrics.ActiveRequests),
		})
	c.Server = &http.Server{
		Addr: cfg.HttpAddr, Handler: handler,
		ReadTimeout:       cfg.HTTPReadTimeout,
		ReadHeaderTimeout: cfg.HTTPReadHeaderTimeout,
		WriteTimeout:      cfg.HTTPWriteTimeout, IdleTimeout: cfg.HTTPIdleTimeout,
	}
	c.GRPCServer = grpctransport.NewServer(
		grpctransport.New(createTrip, getTrip, finishTrip, createPosition, listPositions),
		grpcmiddleware.Tracing(c.telemetry.Traces.Tracer("tripgo/grpc")),
		grpcmiddleware.Logging(c.Logger),
		grpcmiddleware.Metrics(grpcMetrics.Duration, grpcMetrics.ActiveRequests),
		grpcmiddleware.Recover(),
	)
	c.grpcListener, err = new(net.ListenConfig).Listen(ctx, "tcp", cfg.GRPCAddr)
	if err != nil {
		return fmt.Errorf("listen gRPC: %w", err)
	}
	positionsScanner, err := positions.NewScanner(repository, queue, positions.Options{
		CheckInterval: cfg.PositionCheckInterval,
		StaleAfter:    cfg.PositionStaleAfter,
	}, c.Logger, c.telemetry.Metrics.Meter("tripgo/positions"), c.telemetry.Traces.Tracer("tripgo/positions"))
	if err != nil {
		return err
	}
	pushConn, err := grpc.NewClient(cfg.PushGRPCAddr,
		grpc.WithDisableRetry(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(
			grpcmiddleware.ClientTracing(c.telemetry.Traces.Tracer("tripgo/grpc")),
			grpcmiddleware.ClientMetrics(grpcMetrics.ClientDuration),
		))
	if err != nil {
		return fmt.Errorf("create push client: %w", err)
	}
	c.closePush = func() {
		if err := pushConn.Close(); err != nil {
			c.Logger.WarnContext(ctx, "close push connection", "error", err)
		}
	}
	pushLimiter, err := ratelimit.New(cfg.PushRateLimitRPS, cfg.PushRateLimitBurst)
	if err != nil {
		return err
	}
	limitedPush, err := push.NewLimitedClient(pushv1.NewPushServiceClient(pushConn), pushLimiter,
		c.telemetry.Metrics.Meter("tripgo/push"))
	if err != nil {
		return err
	}
	pushClient := push.NewRetryingClient(limitedPush, pushRetry)
	pushGateway := push.NewGateway(pushClient, cfg.PushRequestTimeout)
	worker, err := positions.NewWorker(pushGateway, cfg.PushRequestTimeout, c.Logger,
		c.telemetry.Metrics.Meter("tripgo/positions"), c.telemetry.Traces.Tracer("tripgo/positions"))
	if err != nil {
		return err
	}
	workersCtx, cancelWorkers := context.WithCancel(context.WithoutCancel(ctx))
	c.workersCancel = cancelWorkers
	c.workersDone = make(chan struct{})
	var pool sync.WaitGroup
	for range cfg.PositionWorkers {
		pool.Go(func() { worker.Work(workersCtx, queue) })
	}
	go func() {
		pool.Wait()
		close(c.workersDone)
	}()
	scannerCtx, cancelScanner := context.WithCancel(context.WithoutCancel(ctx))
	c.scannerCancel = cancelScanner
	c.scannerDone = make(chan struct{})
	go func() {
		defer close(c.scannerDone)
		positionsScanner.Scan(scannerCtx)
	}()
	return nil
}

func (c *Container) Serve(ctx context.Context) error {
	c.startCommandConsumer(ctx)
	if c.outboxWorker != nil {
		outboxCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		c.outboxCancel = cancel
		c.outboxDone = make(chan struct{})
		go func() { defer close(c.outboxDone); c.outboxWorker.Run(outboxCtx) }()
	}
	results := make(chan error, 2)
	go func() {
		err := c.Server.ListenAndServe()
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		if err != nil {
			err = fmt.Errorf("serve HTTP: %w", err)
		}
		results <- err
	}()
	go func() {
		err := c.GRPCServer.Serve(c.grpcListener)
		if errors.Is(err, grpc.ErrServerStopped) {
			err = nil
		}
		if err != nil {
			err = fmt.Errorf("serve gRPC: %w", err)
		}
		results <- err
	}()
	select {
	case err := <-results:
		return err
	case <-ctx.Done():
		return nil
	}
}

func (c *Container) startCommandConsumer(ctx context.Context) {
	if c.commandRunner == nil {
		return
	}
	workCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	c.commandsCancel = cancel
	c.commandsDone = make(chan struct{})
	stopCallback := context.AfterFunc(ctx, c.commandRunner.Stop)
	go func() {
		defer close(c.commandsDone)
		defer stopCallback()
		c.Logger.InfoContext(workCtx, "trip command consumer started")
		defer c.Logger.InfoContext(workCtx, "trip command consumer stopped")
		if c.TripCommands != nil {
			defer func() {
				if err := c.TripCommands.CloseContext(workCtx); err != nil && !errors.Is(err, context.Canceled) {
					c.Logger.WarnContext(workCtx, "close trip command consumer", "error", err)
				}
			}()
		}
		if err := c.commandRunner.Run(workCtx); err != nil && !errors.Is(err, context.Canceled) {
			c.Logger.ErrorContext(workCtx, "trip command consumer stopped", "error", err)
		}
	}()
}

func (c *Container) shutdownServers(ctx context.Context) error {
	var httpErr, grpcErr error
	var running sync.WaitGroup
	if c.Server != nil {
		running.Go(func() {
			httpErr = c.Server.Shutdown(ctx)
			if httpErr != nil {
				httpErr = errors.Join(httpErr, c.Server.Close())
			}
		})
	}
	if c.GRPCServer != nil {
		running.Go(func() { grpcErr = c.GRPCServer.Shutdown(ctx) })
	}
	running.Wait()
	err := errors.Join(httpErr, grpcErr)
	// Close also releases a listener when initialization failed before Serve.
	if c.grpcListener != nil {
		if closeErr := c.grpcListener.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
			err = errors.Join(err, closeErr)
		}
	}
	return err
}

func (c *Container) Close(ctx context.Context) error {
	if c.commandRunner != nil {
		c.commandRunner.Stop()
	}
	err := c.shutdownServers(ctx)
	if c.commandsDone != nil {
		select {
		case <-c.commandsDone:
		case <-ctx.Done():
			err = errors.Join(err, fmt.Errorf("drain trip command consumer: %w", ctx.Err()))
		}
		c.commandsCancel()
	}
	if c.scannerCancel != nil {
		c.scannerCancel()
		select {
		case <-c.scannerDone:
		case <-ctx.Done():
			err = errors.Join(err, fmt.Errorf("stop position scanner: %w", ctx.Err()))
		}
	}
	if c.workersCancel != nil {
		select {
		case <-c.workersDone:
		case <-ctx.Done():
			err = errors.Join(err, fmt.Errorf("drain position workers: %w", ctx.Err()))
		}
		c.workersCancel()
	}
	if c.closePush != nil {
		c.closePush()
	}
	if c.TripCommands != nil {
		if closeErr := c.TripCommands.CloseContext(ctx); closeErr != nil {
			err = errors.Join(err, fmt.Errorf("close trip command consumer: %w", closeErr))
		}
	}
	if c.outboxCancel != nil {
		c.outboxCancel()
		select {
		case <-c.outboxDone:
		case <-ctx.Done():
			err = errors.Join(err, fmt.Errorf("stop outbox publisher: %w", ctx.Err()))
		}
	}
	// Metric callbacks need the database during the final collection.
	if c.telemetry != nil {
		if exportErr := c.telemetry.Shutdown(ctx); exportErr != nil {
			c.Logger.WarnContext(ctx, "telemetry shutdown failed", "error", exportErr)
		}
	}
	if c.closeKafka != nil {
		c.closeKafka()
	}
	if c.pool != nil {
		closed := make(chan struct{})
		go func() { c.pool.Close(); close(closed) }()
		select {
		case <-closed:
		case <-ctx.Done():
			err = errors.Join(err, ctx.Err())
		}
	}
	return errors.Join(err, ctx.Err())
}
