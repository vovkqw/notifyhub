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
	amqp091 "github.com/rabbitmq/amqp091-go"
	"golang.org/x/sync/errgroup"

	"github.com/vovkqw/notifyhub/internal/broker"
	"github.com/vovkqw/notifyhub/internal/config"
	"github.com/vovkqw/notifyhub/internal/healthcheck"
	"github.com/vovkqw/notifyhub/internal/notification"
	"github.com/vovkqw/notifyhub/internal/observability"
	"github.com/vovkqw/notifyhub/internal/provider/email"
	"github.com/vovkqw/notifyhub/internal/provider/webhook"
	"github.com/vovkqw/notifyhub/internal/storage/postgres"
	"github.com/vovkqw/notifyhub/internal/store"
	"github.com/vovkqw/notifyhub/internal/version"
	"github.com/vovkqw/notifyhub/internal/worker"
)

// consumerTask связывает очередь и её потребителя.
type consumerTask struct {
	queue    string
	consumer *broker.Consumer
}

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
		"notifyhub-worker",
		version.Version,
		cfg.LogAddSource,
	)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	tracing, err := observability.InitTracing(ctx, observability.TracingConfig{
		ServiceName:    "notifyhub-worker",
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

	if cfg.WorkerConcurrency < 1 {
		return fmt.Errorf("worker concurrency must be at least 1, got %d", cfg.WorkerConcurrency)
	}

	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("create database pool: %w", err)
	}
	defer pool.Close()

	repository := postgres.NewWorkerRepository(pool, store.NewStore(pool))

	metrics := observability.NewMetrics()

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

	metricsSrv := &http.Server{
		Addr:              cfg.MetricsAddr,
		Handler:           healthcheck.WithMetrics(metrics.Handler()),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	handler := newConnectionHandler(repository, emailSender, webhookSender, metrics, cfg, logger)

	g, gctx := errgroup.WithContext(ctx)

	g.Go(func() error {
		return manager.Run(gctx, handler)
	})

	g.Go(func() error {
		if serveErr := metricsSrv.ListenAndServe(); serveErr != nil &&
			!errors.Is(serveErr, http.ErrServerClosed) {
			return fmt.Errorf("serve metrics: %w", serveErr)
		}
		return nil
	})

	g.Go(func() error {
		<-gctx.Done()

		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()

		if shutdownErr := metricsSrv.Shutdown(shutdownCtx); shutdownErr != nil {
			logger.Error("shutdown metrics server", "error", shutdownErr)
			if closeErr := metricsSrv.Close(); closeErr != nil {
				logger.Error("close metrics server", "error", closeErr)
			}
			return fmt.Errorf("shutdown metrics server: %w", shutdownErr)
		}
		return nil
	})

	logger.Info(
		"worker started",
		"concurrency", cfg.WorkerConcurrency,
		"prefetch_per_consumer", 1,
		"metrics_addr", cfg.MetricsAddr,
	)

	if err := g.Wait(); err != nil {
		logger.Error("worker failed", "error", err)
		return err
	}

	logger.Info("worker stopped")

	return nil
}

// newConnectionHandler собирает обработчик одного соединения с брокером.
// Менеджер переподключения вызывает его после каждого установления соединения.
func newConnectionHandler(
	repository worker.Repository,
	emailSender worker.EmailSender,
	webhookSender worker.WebhookSender,
	metrics *observability.Metrics,
	cfg config.Config,
	logger *slog.Logger,
) broker.ConnectionHandler {
	return func(ctx context.Context, conn *broker.Connection) error {
		publisher, err := broker.NewPublisherWithMetrics(conn, metrics)
		if err != nil {
			return fmt.Errorf("create broker publisher: %w", err)
		}
		defer func() {
			if closeErr := publisher.Close(); closeErr != nil {
				logger.Error("close broker publisher", "error", closeErr)
			}
		}()

		service, err := worker.NewService(
			repository,
			emailSender,
			webhookSender,
			publisher,
			worker.Config{
				DeliveryTimeout:  cfg.DeliveryTimeout,
				RetryDelays:      cfg.RetryDelays,
				WebhookSecretKey: cfg.WebhookSecretKey,
				Logger:           logger,
				Metrics:          metrics,
			},
		)
		if err != nil {
			return fmt.Errorf("create worker service: %w", err)
		}

		return runConsumers(ctx, conn, service, metrics, cfg, logger)
	}
}

// instrumentedHandler учитывает активные доставки по каналу из заголовка.
func instrumentedHandler(metrics *observability.Metrics, next broker.ErrorHandler) broker.ErrorHandler {
	return func(ctx context.Context, delivery amqp091.Delivery) (broker.Outcome, error) {
		channel, _ := delivery.Headers[broker.HeaderChannel].(string)
		if channel == "" {
			channel = "unknown"
		}

		metrics.IncWorkerInFlight(channel)
		defer metrics.DecWorkerInFlight(channel)

		return next(ctx, delivery)
	}
}

// runConsumers запускает потребителей и работает до отмены ctx или ошибки.
func runConsumers(
	ctx context.Context,
	conn *broker.Connection,
	service *worker.Service,
	metrics *observability.Metrics,
	cfg config.Config,
	logger *slog.Logger,
) error {
	channels := []notification.Channel{
		notification.ChannelEmail,
		notification.ChannelWebhook,
	}

	consumerCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	handler := instrumentedHandler(metrics, service.Handle)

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
				handler,
				logger,
				broker.WithConsumerMetrics(metrics),
			)
			if consumerErr != nil {
				closeConsumers(tasks, logger)
				return fmt.Errorf("create consumer for %s: %w", queue, consumerErr)
			}

			tasks = append(tasks, consumerTask{queue: queue, consumer: consumer})
		}
	}

	results := make(chan error, len(tasks))

	var workers sync.WaitGroup
	for _, task := range tasks {
		workers.Add(1)
		go func(task consumerTask) {
			defer workers.Done()

			runErr := task.consumer.Run(consumerCtx)
			if closeErr := task.consumer.Close(); closeErr != nil {
				logger.Error("close consumer", "queue", task.queue, "error", closeErr)
			}

			if isConsumerStop(runErr) {
				results <- nil
				return
			}
			results <- fmt.Errorf("run consumer %s: %w", task.queue, runErr)
		}(task)
	}

	var runErr error
	select {
	case runErr = <-results:
		cancel()
	case <-ctx.Done():
	}

	workers.Wait()

	if ctx.Err() != nil {
		return nil
	}

	return runErr
}

// isConsumerStop сообщает, что потребитель завершился штатно.
func isConsumerStop(err error) bool {
	return err == nil ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, broker.ErrConsumerClosed)
}

// closeConsumers закрывает потребителей, созданных до ошибки запуска.
func closeConsumers(tasks []consumerTask, logger *slog.Logger) {
	for _, task := range tasks {
		if err := task.consumer.Close(); err != nil {
			logger.Error("close consumer", "queue", task.queue, "error", err)
		}
	}
}
