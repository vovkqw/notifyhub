// Command worker запускает обработчиков доставки NotifyHub.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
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
	"github.com/vovkqw/notifyhub/internal/notification"
	"github.com/vovkqw/notifyhub/internal/observability"
	"github.com/vovkqw/notifyhub/internal/provider/email"
	"github.com/vovkqw/notifyhub/internal/provider/webhook"
	"github.com/vovkqw/notifyhub/internal/storage/postgres"
	"github.com/vovkqw/notifyhub/internal/store"
	"github.com/vovkqw/notifyhub/internal/version"
	"github.com/vovkqw/notifyhub/internal/worker"
)

const retryDelay = 5 * time.Second

// consumerTask связывает очередь и её потребителя.
type consumerTask struct {
	queue    string
	consumer *broker.Consumer
}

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
		"notifyhub-worker",
		version.Version,
		cfg.LogAddSource,
	)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if cfg.WorkerConcurrency < 1 {
		return fmt.Errorf("worker concurrency must be at least 1, got %d", cfg.WorkerConcurrency)
	}

	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("create database pool: %w", err)
	}
	defer pool.Close()

	repository := postgres.NewWorkerRepository(pool, store.NewStore(pool))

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

	emailSender, err := email.NewSender(email.Config{
		Addr:    cfg.SMTPAddr,
		From:    cfg.SMTPFrom,
		TLS:     cfg.SMTPTLS,
		Timeout: cfg.DeliveryTimeout,
		Logger:  logger,
	})
	if err != nil {
		return fmt.Errorf("create email sender: %w", err)
	}

	webhookSender, err := webhook.NewSender(webhook.Config{
		Timeout:      cfg.DeliveryTimeout,
		Logger:       logger,
		AllowPrivate: cfg.WebhookAllowPrivate,
	})
	if err != nil {
		return fmt.Errorf("create webhook sender: %w", err)
	}

	service, err := worker.NewService(repository, emailSender, webhookSender, publisher, worker.Config{
		DeliveryTimeout:  cfg.DeliveryTimeout,
		RetryDelay:       retryDelay,
		WebhookSecretKey: cfg.WebhookSecretKey,
		Logger:           logger,
	})
	if err != nil {
		return fmt.Errorf("create worker service: %w", err)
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

	channels := []notification.Channel{
		notification.ChannelEmail,
		notification.ChannelWebhook,
	}

	// На каждый канал запускаем N независимых потребителей.
	// У каждого свой канал RabbitMQ и prefetch=1, поэтому суммарно
	// на один канал приходится N неподтверждённых доставок.
	tasks := make([]consumerTask, 0, cfg.WorkerConcurrency*len(channels))
	for _, channel := range channels {
		queue := broker.DeliveryQueue(channel)
		for i := 0; i < cfg.WorkerConcurrency; i++ {
			consumer, consumerErr := broker.NewConsumerWithError(
				conn,
				queue,
				1,
				service.Handle,
				logger,
			)
			if consumerErr != nil {
				closeConsumers(tasks, logger)
				return fmt.Errorf("create consumer for %s: %w", queue, consumerErr)
			}

			tasks = append(tasks, consumerTask{queue: queue, consumer: consumer})
		}
	}

	errCh := make(chan error, len(tasks)+1)

	var workers sync.WaitGroup
	for _, task := range tasks {
		workers.Add(1)
		go func(task consumerTask) {
			defer workers.Done()
			defer func() {
				if closeErr := task.consumer.Close(); closeErr != nil {
					logger.Error("close consumer", "queue", task.queue, "error", closeErr)
				}
			}()

			if runErr := task.consumer.Run(runCtx); runErr != nil &&
				!errors.Is(runErr, context.Canceled) &&
				!errors.Is(runErr, broker.ErrConsumerClosed) {
				errCh <- fmt.Errorf("run consumer %s: %w", task.queue, runErr)
			}
		}(task)
	}

	go func() {
		if serveErr := metricsSrv.ListenAndServe(); serveErr != nil &&
			!errors.Is(serveErr, http.ErrServerClosed) {
			errCh <- fmt.Errorf("serve metrics: %w", serveErr)
		}
	}()

	logger.Info(
		"worker started",
		"concurrency", cfg.WorkerConcurrency,
		"prefetch_per_consumer", 1,
		"metrics_addr", cfg.MetricsAddr,
	)

	var runErr error

	select {
	case runErr = <-errCh:
		logger.Error("worker component failed", "error", runErr)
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
		logger.Warn("worker shutdown timed out")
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

	logger.Info("worker stopped")

	return nil
}

// closeConsumers закрывает потребителей, созданных до ошибки запуска.
func closeConsumers(tasks []consumerTask, logger *slog.Logger) {
	for _, task := range tasks {
		if err := task.consumer.Close(); err != nil {
			logger.Error("close consumer", "queue", task.queue, "error", err)
		}
	}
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
