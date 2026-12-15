package container

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"

	"github.com/Kirill1705/m3305_vikhrenko_go/internal/config"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/consumer/tripcommands"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/gateway/push"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/infra/kafka"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/infra/telemetry"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/subscriptions"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/worker/outbox"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/worker/positions"
)

type Application struct {
	server         *http.Server
	pool           *pgxpool.Pool
	telemetry      *telemetry.Telemetry
	cfg            config.Config
	cancelRequests context.CancelFunc
	positionPool   *positions.Pool
	push           *push.Client
	rpc            *grpc.Server
	rpcHealth      *health.Server
	watch          *subscriptions.Positions
	publisher      *kafka.Publisher
	consumer       *tripcommands.Consumer
	outbox         *outbox.Publisher
	cancelOutbox   context.CancelFunc
	outboxDone     chan struct{}
}

func (app *Application) Run(ctx context.Context) error {
	listenerConfig := net.ListenConfig{}
	listener, err := listenerConfig.Listen(ctx, "tcp", app.cfg.HTTPAddr)
	if err != nil {
		return errors.Join(fmt.Errorf("listen HTTP: %w", err), app.stop(ctx))
	}

	rpcListener, err := listenerConfig.Listen(ctx, "tcp", app.cfg.GRPCAddr)
	if err != nil {
		return errors.Join(fmt.Errorf("listen gRPC: %w", err), listener.Close(), app.stop(ctx))
	}

	app.positionPool.Start(context.WithoutCancel(ctx))
	app.consumer.Start(context.WithoutCancel(ctx))
	outboxCtx, cancelOutbox := context.WithCancel(context.WithoutCancel(ctx))
	app.cancelOutbox = cancelOutbox
	app.outboxDone = make(chan struct{})
	go func() {
		defer close(app.outboxDone)
		app.outbox.Run(outboxCtx)
	}()
	serveErrors := make(chan error, 2)
	go func() { serveErrors <- app.rpc.Serve(rpcListener) }()
	go func() {
		serveErrors <- app.server.Serve(listener)
	}()
	app.telemetry.Logger.Info("service started", "http_addr", listener.Addr().String(), "grpc_addr", rpcListener.Addr().String())

	var serveError error
	select {
	case <-ctx.Done():
		app.telemetry.Logger.Info("stopping service")
	case err := <-serveErrors:
		if err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, grpc.ErrServerStopped) {
			serveError = fmt.Errorf("serve HTTP: %w", err)
		}
	}

	shutdownError := app.stop(ctx)
	if err := errors.Join(serveError, shutdownError); err != nil {
		return err
	}
	app.telemetry.Logger.Info("service stopped")
	return nil
}

func (app *Application) stop(parent context.Context) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), app.cfg.ShutdownTimeout)
	defer cancel()
	app.rpcHealth.Shutdown()
	app.watch.Close()
	rpcStopped := make(chan struct{})
	go func() {
		app.rpc.GracefulStop()
		close(rpcStopped)
	}()
	var result error
	if err := app.server.Shutdown(ctx); err != nil {
		app.cancelRequests()
		result = errors.Join(fmt.Errorf("shutdown HTTP: %w", err), app.server.Close())
	}
	app.cancelRequests()
	select {
	case <-rpcStopped:
	case <-ctx.Done():
		app.rpc.Stop()
		result = errors.Join(result, fmt.Errorf("shutdown gRPC: %w", ctx.Err()))
	}
	if app.cancelOutbox != nil {
		app.cancelOutbox()
		select {
		case <-app.outboxDone:
		case <-ctx.Done():
			result = errors.Join(result, fmt.Errorf("stop outbox publisher: %w", ctx.Err()))
		}
	}
	if err := app.consumer.Stop(ctx); err != nil {
		result = errors.Join(result, fmt.Errorf("stop Kafka consumer: %w", err))
	}
	if err := app.positionPool.Stop(ctx); err != nil {
		result = errors.Join(result, fmt.Errorf("stop position workers: %w", err))
	}
	result = errors.Join(result, app.push.Close())
	if err := app.telemetry.Shutdown(ctx); err != nil {
		app.telemetry.Logger.WarnContext(ctx, "telemetry shutdown failed", "error", err)
	}
	app.publisher.Close()
	closed := make(chan struct{})
	go func() { app.pool.Close(); close(closed) }()
	select {
	case <-closed:
		if err := ctx.Err(); err != nil {
			return errors.Join(result, fmt.Errorf("SHUTDOWN_TIMEOUT exceeded: %w", err))
		}
	case <-ctx.Done():
		return errors.Join(result, fmt.Errorf("SHUTDOWN_TIMEOUT exceeded: %w", ctx.Err()))
	}
	return result
}
