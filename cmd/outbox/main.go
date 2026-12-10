// Command outbox запускает relay outbox и janitor NotifyHub.
package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/vovkqw/notifyhub/internal/broker"
	"github.com/vovkqw/notifyhub/internal/config"
	"github.com/vovkqw/notifyhub/internal/observability"
	"github.com/vovkqw/notifyhub/internal/outbox"
	"github.com/vovkqw/notifyhub/internal/storage/postgres"
	"github.com/vovkqw/notifyhub/internal/store"
	"github.com/vovkqw/notifyhub/internal/version"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	logger := observability.NewWithWriter(
		os.Stdout,
		cfg.LogLevel,
		"notifyhub-outbox",
		version.Version,
		cfg.LogAddSource,
	)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("create database pool: %w", err)
	}
	defer pool.Close()

	repository := postgres.NewOutboxRepository(store.NewStore(pool))

	conn, err := broker.Dial(cfg.RabbitMQURL)
	if err != nil {
		return fmt.Errorf("dial rabbitmq: %w", err)
	}
	defer func() {
		_ = conn.Close()
	}()

	if err := declareTopology(conn, cfg.RetryDelays); err != nil {
		return err
	}

	publisher, err := broker.NewPublisher(conn)
	if err != nil {
		return fmt.Errorf("create broker publisher: %w", err)
	}
	defer func() {
		_ = publisher.Close()
	}()

	relayID, err := outbox.NewRelayID()
	if err != nil {
		return fmt.Errorf("build relay id: %w", err)
	}

	relay, err := outbox.NewRelay(repository, publisher, outbox.RelayConfig{
		RelayID:      relayID,
		BatchSize:    cfg.OutboxBatchSize,
		PollInterval: cfg.OutboxPollInterval,
		Logger:       logger,
	})
	if err != nil {
		return fmt.Errorf("create outbox relay: %w", err)
	}

	janitor, err := outbox.NewJanitor(repository, outbox.JanitorConfig{
		RetentionOutbox:      cfg.RetentionOutbox,
		RetentionReplayAudit: cfg.RetentionReplayAudit,
		Logger:               logger,
	})
	if err != nil {
		return fmt.Errorf("create outbox janitor: %w", err)
	}

	metricsSrv := &http.Server{
		Addr:              cfg.MetricsAddr,
		Handler:           promhttp.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	errCh := make(chan error, 3)

	var workers sync.WaitGroup
	workers.Add(2)

	go func() {
		defer workers.Done()
		if err := relay.Run(runCtx); err != nil {
			errCh <- fmt.Errorf("run outbox relay: %w", err)
		}
	}()

	go func() {
		defer workers.Done()
		if err := janitor.Run(runCtx); err != nil {
			errCh <- fmt.Errorf("run outbox janitor: %w", err)
		}
	}()

	go func() {
		if err := metricsSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("serve metrics: %w", err)
		}
	}()

	logger.Info(
		"outbox worker started",
		"relay_id", relayID,
		"metrics_addr", cfg.MetricsAddr,
	)

	var runErr error
	select {
	case runErr = <-errCh:
		logger.Error("outbox component failed", "error", runErr)
		cancelRun()
	case <-ctx.Done():
		logger.Info("shutdown signal received")
		cancelRun()
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()

	workersDone := make(chan struct{})
	go func() {
		workers.Wait()
		close(workersDone)
	}()

	select {
	case <-workersDone:
	case <-shutdownCtx.Done():
		logger.Warn("outbox workers shutdown timed out")
	}

	if err := publisher.Close(); err != nil {
		logger.Error("close broker publisher", "error", err)
	}
	if err := conn.Close(); err != nil {
		logger.Error("close rabbitmq connection", "error", err)
	}
	if err := metricsSrv.Shutdown(shutdownCtx); err != nil {
		logger.Error("shutdown metrics server", "error", err)
		if closeErr := metricsSrv.Close(); closeErr != nil {
			logger.Error("close metrics server", "error", closeErr)
		}
		if runErr == nil {
			runErr = fmt.Errorf("shutdown metrics server: %w", err)
		}
	}

	pool.Close()

	if runErr != nil {
		return runErr
	}

	logger.Info("outbox worker stopped")

	return nil
}

// declareTopology объявляет exchanges, очереди и bindings на отдельном канале.
func declareTopology(conn *broker.Connection, delays []time.Duration) error {
	topology, err := broker.BuildTopology(delays)
	if err != nil {
		return fmt.Errorf("build broker topology: %w", err)
	}

	channel, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("open topology channel: %w", err)
	}

	declareErr := topology.Declare(channel)
	closeErr := channel.Close()
	if declareErr != nil {
		return fmt.Errorf("declare broker topology: %w", declareErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close topology channel: %w", closeErr)
	}

	return nil
}
