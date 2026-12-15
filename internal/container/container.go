package container

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	"github.com/Kirill1705/m3305_vikhrenko_go/internal/config"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/consumer/tripcommands"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/gateway/push"
	tripv1 "github.com/Kirill1705/m3305_vikhrenko_go/internal/generated/trip/v1"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/grpc/observe"
	rpctrip "github.com/Kirill1705/m3305_vikhrenko_go/internal/grpc/trip"
	transport "github.com/Kirill1705/m3305_vikhrenko_go/internal/http"
	createhandler "github.com/Kirill1705/m3305_vikhrenko_go/internal/http/trip/create"
	createpositionhandler "github.com/Kirill1705/m3305_vikhrenko_go/internal/http/trip/createposition"
	finishhandler "github.com/Kirill1705/m3305_vikhrenko_go/internal/http/trip/finish"
	gethandler "github.com/Kirill1705/m3305_vikhrenko_go/internal/http/trip/get"
	listpositionshandler "github.com/Kirill1705/m3305_vikhrenko_go/internal/http/trip/listpositions"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/infra/kafka"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/infra/postgres"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/infra/postgres/transaction"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/infra/telemetry"
	outboxrepo "github.com/Kirill1705/m3305_vikhrenko_go/internal/repository/outbox"
	repository "github.com/Kirill1705/m3305_vikhrenko_go/internal/repository/trip"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/subscriptions"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/usecase/trip/create"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/usecase/trip/createposition"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/usecase/trip/finish"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/usecase/trip/get"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/usecase/trip/listpositions"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/worker/outbox"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/worker/positions"
)

func New(ctx context.Context, cfg config.Config) (_ *Application, err error) {
	signals, err := telemetry.New(ctx, cfg)
	if err != nil {
		return nil, err
	}
	var pool *pgxpool.Pool
	var pushClient *push.Client
	var publisher *kafka.Publisher
	var consumer *tripcommands.Consumer
	defer func() {
		if err != nil {
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.ShutdownTimeout)
			defer cancel()
			if consumer != nil {
				err = errors.Join(err, consumer.Stop(cleanupCtx))
			}
			err = errors.Join(err, signals.Shutdown(cleanupCtx))
			if publisher != nil {
				publisher.Close()
			}
			if pushClient != nil {
				err = errors.Join(err, pushClient.Close())
			}
			if pool != nil {
				pool.Close()
			}
		}
	}()
	poolConfig, err := postgres.PoolConfig(cfg, signals.Traces, signals.Metrics)
	if err != nil {
		return nil, err
	}
	connectCtx, cancel := context.WithTimeout(ctx, cfg.DatabaseConnectTimeout)
	defer cancel()
	pool, err = pgxpool.NewWithConfig(connectCtx, poolConfig)
	if err != nil {
		return nil, fmt.Errorf("create PostgreSQL pool: %w", err)
	}
	if err = postgres.Ping(connectCtx, pool); err != nil {
		return nil, err
	}
	repo := repository.NewRepository(pool, cfg.DatabaseQueryTimeout)
	tx := transaction.NewTransactionManager(pool, cfg.DatabaseQueryTimeout)
	rpcTracer := signals.Traces.Tracer("tripgo/grpc")
	rpcMeter := signals.Metrics.Meter("tripgo/grpc")
	pushObserve, err := observe.Client(rpcTracer, rpcMeter)
	if err != nil {
		return nil, err
	}
	pushClient, err = push.New(cfg.Positions, cfg.Resilience, pushObserve, rpcMeter, signals.Logger)
	if err != nil {
		return nil, err
	}
	positionPool, err := positions.New(positions.Config{
		CheckInterval: cfg.Positions.CheckInterval, StaleAfter: cfg.Positions.StaleAfter,
		BatchSize: cfg.Positions.BatchSize,
		Workers:   cfg.Positions.Workers, QueueSize: cfg.Positions.QueueSize,
	}, repo, pushClient, signals.Logger, signals.Traces.Tracer("tripgo/positions"), signals.Metrics.Meter("tripgo/positions"))
	if err != nil {
		return nil, err
	}
	createUsecase := create.New(repo, tx, signals, cfg.IdempotencyTTL)
	getUsecase := get.New(repo)
	kafkaTracer := signals.Traces.Tracer("tripgo/kafka")
	kafkaMeter := signals.Metrics.Meter("tripgo/kafka")
	publisher, err = kafka.NewPublisher(cfg.Messaging, cfg.Resilience, kafkaTracer, kafkaMeter, signals.Logger)
	if err != nil {
		return nil, err
	}
	kafkaEvents, err := kafka.NewEvents(publisher, cfg.Messaging.EventsTopic, kafkaMeter)
	if err != nil {
		return nil, err
	}
	consumer, err = tripcommands.New(cfg.Messaging, createUsecase, publisher, signals.Logger, kafkaTracer, kafkaMeter)
	if err != nil {
		return nil, err
	}
	if err = publisher.ObserveLag(kafkaMeter, cfg.Messaging.Group, cfg.Messaging.CommandsTopic); err != nil {
		return nil, err
	}

	watch := subscriptions.New()
	events := tripEvents{signals: signals, watch: watch}
	pending := outboxrepo.New(pool, cfg.DatabaseQueryTimeout)
	finishUsecase := finish.New(repo, tx, events, positionPool, pending)
	outboxTx := transaction.NewTransactionManager(pool, cfg.Messaging.Timeout+2*cfg.DatabaseQueryTimeout)
	outboxPublisher, err := outbox.New(cfg.Outbox, pending, outboxTx, kafkaEvents, cfg.Resilience.Backoff,
		signals.Logger, signals.Metrics.Meter("tripgo/outbox"))
	if err != nil {
		return nil, err
	}
	savePosition := createposition.New(repo, tx, positionPool, events)
	listPositions := listpositions.New(repo)
	handler, err := transport.NewHandler(transport.Dependencies{
		Create: createhandler.New(createUsecase), Get: gethandler.New(getUsecase), Finish: finishhandler.New(finishUsecase),
		CreatePosition: createpositionhandler.New(savePosition),
		ListPositions:  listpositionshandler.New(listPositions),
		Readiness:      pool, Logger: signals.Logger, TracerProvider: signals.Traces, MeterProvider: signals.Metrics,
	}, cfg.DatabaseQueryTimeout, cfg.HTTPMaxBodyBytes)
	if err != nil {
		return nil, err
	}
	if err = signals.ObserveActive(repo.CountActive); err != nil {
		return nil, fmt.Errorf("register active trips gauge: %w", err)
	}
	interceptors, err := observe.NewServer(signals.Logger, rpcTracer, rpcMeter)
	if err != nil {
		return nil, err
	}
	rpc := grpc.NewServer(grpc.UnaryInterceptor(interceptors.Unary), grpc.StreamInterceptor(interceptors.Stream))
	tripv1.RegisterTripServiceServer(rpc, rpctrip.New(createUsecase, getUsecase, finishUsecase, savePosition, listPositions, watch))
	rpcHealth := health.NewServer()
	rpcHealth.SetServingStatus(tripv1.TripService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(rpc, rpcHealth)
	reflection.Register(rpc)

	requestCtx, cancelRequests := context.WithCancel(context.WithoutCancel(ctx))
	server := &http.Server{Addr: cfg.HTTPAddr, Handler: handler, ReadTimeout: cfg.HTTPReadTimeout, ReadHeaderTimeout: cfg.HTTPReadHeaderTimeout, WriteTimeout: cfg.HTTPWriteTimeout, IdleTimeout: cfg.HTTPIdleTimeout, ErrorLog: slog.NewLogLogger(signals.Logger.Handler(), slog.LevelError), BaseContext: func(net.Listener) context.Context { return requestCtx }}
	return &Application{
		server: server, pool: pool, telemetry: signals, cfg: cfg, cancelRequests: cancelRequests,
		positionPool: positionPool, push: pushClient,
		rpc: rpc, rpcHealth: rpcHealth, watch: watch, publisher: publisher, consumer: consumer,
		outbox: outboxPublisher,
	}, nil
}
