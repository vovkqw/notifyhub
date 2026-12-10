// Command api запускает API-сервер NotifyHub.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"

	"github.com/vovkqw/notifyhub/internal/api"
	"github.com/vovkqw/notifyhub/internal/api/gateway"
	"github.com/vovkqw/notifyhub/internal/config"
	"github.com/vovkqw/notifyhub/internal/healthcheck"
	"github.com/vovkqw/notifyhub/internal/notification"
	"github.com/vovkqw/notifyhub/internal/observability"
	"github.com/vovkqw/notifyhub/internal/storage/postgres"
	"github.com/vovkqw/notifyhub/internal/store"
	"github.com/vovkqw/notifyhub/internal/version"
	webhookguard "github.com/vovkqw/notifyhub/internal/webhook"
)

func main() {
	if handled, err := healthcheck.MaybeRun(os.Args[1:], "HTTP_ADDR", "/healthz"); handled {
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

	logger := observability.NewWithWriter(os.Stdout, cfg.LogLevel, "notifyhub-api", version.Version, cfg.LogAddSource)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	tracing, err := observability.InitTracing(ctx, observability.TracingConfig{
		ServiceName:    "notifyhub-api",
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

	metrics := observability.NewMetrics()

	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("create database pool: %w", err)
	}
	defer pool.Close()

	lis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		return fmt.Errorf("listen grpc %s: %w", cfg.GRPCAddr, err)
	}

	notificationStore := store.NewStore(pool)
	notificationService := notification.NewService(
		notificationStore,
		notification.WithIdempotencyTTL(cfg.IdempotencyTTL),
		notification.WithMetrics(metrics),
	)

	webhookEndpointRepository := postgres.NewWebhookEndpointRepository(notificationStore)
	webhookGuard := webhookguard.NewGuard(cfg.WebhookAllowPrivate, nil, logger)
	webhookEndpointService, err := notification.NewWebhookEndpointService(
		webhookEndpointRepository,
		cfg.WebhookSecretKey,
		notification.WithWebhookGuard(webhookGuard),
	)
	if err != nil {
		_ = lis.Close()
		return fmt.Errorf("create webhook endpoint service: %w", err)
	}

	apiSrv, err := api.NewServer(
		cfg,
		logger,
		api.WithNotificationService(notificationService),
		api.WithWebhookEndpointService(webhookEndpointService),
		api.WithMetrics(metrics),
	)
	if err != nil {
		_ = lis.Close()
		return fmt.Errorf("create api server: %w", err)
	}

	gw, err := gateway.New(ctx, cfg.GRPCAddr, logger, gateway.WithMetrics(metrics))
	if err != nil {
		apiSrv.GRPC.Stop()
		if closeErr := lis.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
			logger.Error("close grpc listener", "error", closeErr)
		}
		return fmt.Errorf("create http gateway: %w", err)
	}

	httpSrv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           newRootHandler(gw, pool),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	metricsSrv := &http.Server{
		Addr:              cfg.MetricsAddr,
		Handler:           healthcheck.WithMetrics(metrics.Handler()),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 3)
	go func() {
		if err := apiSrv.GRPC.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			errCh <- fmt.Errorf("serve grpc: %w", err)
		}
	}()
	go func() {
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("serve http: %w", err)
		}
	}()
	go func() {
		if err := metricsSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("serve metrics: %w", err)
		}
	}()

	logger.Info("starting grpc server", "addr", cfg.GRPCAddr)
	logger.Info("starting http server", "addr", cfg.HTTPAddr)
	logger.Info("starting metrics server", "addr", cfg.MetricsAddr)

	var runErr error
	select {
	case runErr = <-errCh:
		logger.Error("server failed", "error", runErr)
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()

	apiSrv.Health.Shutdown()

	grpcDone := make(chan struct{})
	go func() {
		apiSrv.GRPC.GracefulStop()
		close(grpcDone)
	}()

	select {
	case <-grpcDone:
	case <-shutdownCtx.Done():
		logger.Warn("grpc graceful stop timed out; forcing stop")
		apiSrv.GRPC.Stop()
		<-grpcDone
	}

	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		logger.Error("shutdown http server", "error", err)
		if closeErr := httpSrv.Close(); closeErr != nil {
			logger.Error("close http server", "error", closeErr)
		}
		if runErr == nil {
			runErr = fmt.Errorf("shutdown http server: %w", err)
		}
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

	if err := gw.Close(); err != nil {
		logger.Error("close http gateway", "error", err)
		if runErr == nil {
			runErr = fmt.Errorf("close http gateway: %w", err)
		}
	}

	pool.Close()

	if err := lis.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		logger.Error("close grpc listener", "error", err)
	}

	if runErr != nil {
		return runErr
	}

	logger.Info("api server stopped")
	return nil
}

func newRootHandler(gw *gateway.Gateway, pool *pgxpool.Pool) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /healthz", gateway.HealthHandler())
	mux.Handle("GET /readyz", gateway.ReadyHandler(pool))
	mux.Handle("/", gw.Handler)
	return mux
}

func newHandler(logger *slog.Logger) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		if _, err := io.WriteString(w, `{"status":"ok"}`); err != nil {
			logger.Error("write health response", "error", err)
		}
	})
	return mux
}
