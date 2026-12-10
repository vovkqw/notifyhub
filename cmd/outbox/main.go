// Command outbox запускает relay outbox и janitor NotifyHub.
package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"

	"github.com/vovkqw/notifyhub/internal/broker"
	"github.com/vovkqw/notifyhub/internal/config"
	"github.com/vovkqw/notifyhub/internal/healthcheck"
	"github.com/vovkqw/notifyhub/internal/observability"
	"github.com/vovkqw/notifyhub/internal/outbox"
	"github.com/vovkqw/notifyhub/internal/storage/postgres"
	"github.com/vovkqw/notifyhub/internal/store"
	"github.com/vovkqw/notifyhub/internal/version"
)

func main() {
	if handled, err := healthcheck.MaybeRun(os.Args[1:], "METRICS_ADDR", "/healthz"); handled {
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}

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

	metrics := observability.NewMetrics()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	tracing, err := observability.InitTracing(ctx, observability.TracingConfig{
		ServiceName:    "notifyhub-outbox",
		ServiceVersion: version.Version,
		Environment:    cfg.AppEnv,
		Endpoint:       cfg.OTELExporterEndpoint,
		SampleRatio:    cfg.OTELSampleRatio,
		Logger:         logger,
	})
	if err != nil {
		return fmt.Errorf("init tracing: %w", err)
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if shutdownErr := tracing.Shutdown(shutdownCtx); shutdownErr != nil {
			logger.Error("shutdown tracing", "error", shutdownErr)
		}
	}()

	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("create database pool: %w", err)
	}
	defer pool.Close()

	repository := postgres.NewOutboxRepository(store.NewStore(pool))

	relayID, err := outbox.NewRelayID()
	if err != nil {
		return fmt.Errorf("build relay id: %w", err)
	}

	janitor, err := outbox.NewJanitor(repository, outbox.JanitorConfig{
		RetentionOutbox:      cfg.RetentionOutbox,
		RetentionReplayAudit: cfg.RetentionReplayAudit,
		Logger:               logger,
	})
	if err != nil {
		return fmt.Errorf("create outbox janitor: %w", err)
	}

	statsReporter, err := outbox.NewStatsReporter(repository, metrics, outbox.StatsReporterConfig{
		Logger: logger,
	})
	if err != nil {
		return fmt.Errorf("create outbox stats reporter: %w", err)
	}

	metricsSrv := &http.Server{
		Addr:              cfg.MetricsAddr,
		Handler:           healthcheck.WithMetrics(metrics.Handler()),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	manager, err := broker.NewManager(broker.ManagerConfig{
		URL:                cfg.RabbitMQURL,
		RetryDelays:        cfg.RetryDelays,
		Logger:             logger,
		Metrics:            metrics,
		HandlerStopTimeout: cfg.ShutdownTimeout,
	})
	if err != nil {
		return fmt.Errorf("create broker manager: %w", err)
	}

	// На каждое соединение создаём publisher и relay. После потери связи
	// контекст обработчика отменяется, relay завершает текущую пачку,
	// publisher закрывается, а manager переподключается и запускает relay снова.
	handler := func(handlerCtx context.Context, conn *broker.Connection) error {
		publisher, err := broker.NewPublisherWithMetrics(conn, metrics)
		if err != nil {
			return fmt.Errorf("create broker publisher: %w", err)
		}
		defer func() {
			if closeErr := publisher.Close(); closeErr != nil {
				logger.Error("close broker publisher", "error", closeErr)
			}
		}()

		relay, err := outbox.NewRelay(repository, publisher, outbox.RelayConfig{
			RelayID:      relayID,
			BatchSize:    cfg.OutboxBatchSize,
			PollInterval: cfg.OutboxPollInterval,
			Logger:       logger,
			Metrics:      metrics,
		})
		if err != nil {
			return fmt.Errorf("create outbox relay: %w", err)
		}

		return relay.Run(handlerCtx)
	}

	group, gctx := errgroup.WithContext(ctx)

	group.Go(func() error {
		if runErr := manager.Run(gctx, handler); runErr != nil {
			return fmt.Errorf("run broker manager: %w", runErr)
		}
		return nil
	})

	// Janitor и reporter не зависят от соединения с брокером и продолжают
	// работу во время переподключений.
	group.Go(func() error {
		if runErr := janitor.Run(gctx); runErr != nil {
			return fmt.Errorf("run outbox janitor: %w", runErr)
		}
		return nil
	})

	group.Go(func() error {
		if runErr := statsReporter.Run(gctx); runErr != nil {
			return fmt.Errorf("run outbox stats reporter: %w", runErr)
		}
		return nil
	})

	group.Go(func() error {
		if serveErr := metricsSrv.ListenAndServe(); serveErr != nil &&
			!errors.Is(serveErr, http.ErrServerClosed) {
			return fmt.Errorf("serve metrics: %w", serveErr)
		}
		return nil
	})

	group.Go(func() error {
		<-gctx.Done()

		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()

		if shutdownErr := metricsSrv.Shutdown(shutdownCtx); shutdownErr != nil {
			logger.Error("shutdown metrics server", "error", shutdownErr)
			return fmt.Errorf("shutdown metrics server: %w", shutdownErr)
		}
		return nil
	})

	logger.Info(
		"outbox worker started",
		"relay_id", relayID,
		"metrics_addr", cfg.MetricsAddr,
	)

	if err := group.Wait(); err != nil {
		logger.Error("outbox worker failed", "error", err)
		return err
	}

	logger.Info("outbox worker stopped")

	return nil
}
