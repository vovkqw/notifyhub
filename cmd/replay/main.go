// Command replay возвращает сообщения из DLQ в доставку.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rabbitmq/amqp091-go"

	"github.com/vovkqw/notifyhub/internal/broker"
	"github.com/vovkqw/notifyhub/internal/config"
	"github.com/vovkqw/notifyhub/internal/notification"
	"github.com/vovkqw/notifyhub/internal/observability"
	"github.com/vovkqw/notifyhub/internal/replay"
	"github.com/vovkqw/notifyhub/internal/storage/postgres"
	"github.com/vovkqw/notifyhub/internal/store"
	"github.com/vovkqw/notifyhub/internal/version"
)

type options struct {
	channel        notification.Channel
	notificationID uuid.UUID
	limit          int
	dryRun         bool
	yes            bool
	reason         string
	idleTimeout    time.Duration
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	opts, err := parseOptions(os.Args[1:])
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}

		return err
	}

	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	logger := observability.NewWithWriter(
		os.Stdout,
		cfg.LogLevel,
		"notifyhub-replay",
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

	metrics := observability.NewMetrics()
	service, err := replay.NewService(
		postgres.NewReplayRepository(store.NewStore(pool)),
		logger,
		replay.WithMetrics(metrics),
	)
	if err != nil {
		return fmt.Errorf("create replay service: %w", err)
	}

	conn, err := broker.Dial(cfg.RabbitMQURL)
	if err != nil {
		return fmt.Errorf("dial rabbitmq: %w", err)
	}
	defer func() {
		if closeErr := conn.Close(); closeErr != nil {
			logger.Error("close rabbitmq connection", "error", closeErr)
		}
	}()

	if err := declareTopology(conn, cfg.RetryDelays); err != nil {
		return err
	}

	consumeChannel, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("open replay channel: %w", err)
	}
	defer func() {
		if closeErr := consumeChannel.Close(); closeErr != nil &&
			!errors.Is(closeErr, amqp091.ErrClosed) {
			logger.Error("close replay channel", "error", closeErr)
		}
	}()

	if err := consumeChannel.Qos(10, 0, false); err != nil {
		return fmt.Errorf("set replay qos: %w", err)
	}

	queues := []notification.Channel{opts.channel}
	if opts.channel == "" {
		queues = []notification.Channel{
			notification.ChannelEmail,
			notification.ChannelWebhook,
		}
	}

	var summary replay.Summary
	remaining := opts.limit

	for _, channel := range queues {
		if remaining <= 0 || ctx.Err() != nil {
			break
		}

		queue := broker.DLQ(channel)
		info, inspectErr := consumeChannel.QueueInspect(queue) //nolint:staticcheck // нужен размер DLQ перед consume
		if inspectErr != nil {
			printSummary(summary)
			return fmt.Errorf("inspect queue %s: %w", queue, inspectErr)
		}
		if info.Messages == 0 {
			logger.Info("replay queue is empty", "queue", queue)
			continue
		}

		// Ограничиваем пакет текущим размером очереди, чтобы dry-run с одним
		// сообщением не получал его повторно после requeue.
		queueLimit := remaining
		if info.Messages < queueLimit {
			queueLimit = info.Messages
		}

		runner, runnerErr := replay.NewRunner(service, replay.RunnerConfig{
			Limit:          queueLimit,
			DryRun:         opts.dryRun,
			NotificationID: opts.notificationID,
			Actor:          replayActor(),
			Reason:         opts.reason,
			Logger:         logger,
			Output:         os.Stdout,
		})
		if runnerErr != nil {
			printSummary(summary)
			return fmt.Errorf("create replay runner: %w", runnerErr)
		}

		queueSummary, runErr := runQueue(ctx, runner, consumeChannel, queue, opts.idleTimeout, logger)
		summary.Scanned += queueSummary.Scanned
		summary.Replayed += queueSummary.Replayed
		summary.Skipped += queueSummary.Skipped
		summary.Filtered += queueSummary.Filtered
		summary.DryRun += queueSummary.DryRun
		remaining -= queueSummary.Scanned

		if runErr != nil {
			printSummary(summary)
			if errors.Is(runErr, context.Canceled) {
				logger.Info("replay interrupted")
				return nil
			}

			return runErr
		}
	}

	printSummary(summary)

	return nil
}

// parseOptions читает и проверяет флаги CLI.
func parseOptions(args []string) (options, error) {
	flags := flag.NewFlagSet("replay", flag.ContinueOnError)
	flags.SetOutput(os.Stderr)

	channelFlag := flags.String("channel", "", "channel: email, webhook or empty for all")
	notificationFlag := flags.String("notification", "", "notification UUID, empty for all")
	limitFlag := flags.Int("limit", 10, "maximum messages to consume (1..1000)")
	dryRunFlag := flags.Bool("dry-run", false, "print replay plan without changing the database")
	yesFlag := flags.Bool("yes", false, "confirm actual replay")
	reasonFlag := flags.String("reason", "manual replay", "replay reason for audit")
	idleTimeoutFlag := flags.Duration("idle-timeout", 2*time.Second, "idle timeout per DLQ")

	if err := flags.Parse(args); err != nil {
		return options{}, err
	}

	var (
		opts    options
		channel string
	)

	channel = strings.TrimSpace(*channelFlag)
	switch channel {
	case "", string(notification.ChannelEmail), string(notification.ChannelWebhook):
		opts.channel = notification.Channel(channel)
	default:
		return options{}, errors.New("--channel must be email, webhook or empty")
	}

	if raw := strings.TrimSpace(*notificationFlag); raw != "" {
		notificationID, err := uuid.Parse(raw)
		if err != nil {
			return options{}, fmt.Errorf("parse --notification: %w", err)
		}
		opts.notificationID = notificationID
	}

	if *limitFlag < 1 || *limitFlag > 1000 {
		return options{}, fmt.Errorf("--limit must be between 1 and 1000, got %d", *limitFlag)
	}
	opts.limit = *limitFlag

	opts.dryRun = *dryRunFlag
	opts.yes = *yesFlag

	opts.reason = strings.TrimSpace(*reasonFlag)
	if opts.reason == "" {
		return options{}, errors.New("--reason must not be empty")
	}

	if *idleTimeoutFlag <= 0 {
		return options{}, fmt.Errorf("--idle-timeout must be positive, got %s", *idleTimeoutFlag)
	}
	opts.idleTimeout = *idleTimeoutFlag

	if !opts.dryRun && !opts.yes {
		return options{}, errors.New("actual replay requires --yes; use --dry-run to preview")
	}

	return opts, nil
}

// runQueue обрабатывает одну DLQ и отменяет её consumer после runner.
func runQueue(
	ctx context.Context,
	runner *replay.Runner,
	channel *amqp091.Channel,
	queue string,
	idleTimeout time.Duration,
	logger *slog.Logger,
) (replay.Summary, error) {
	source, err := newRabbitSource(channel, queue, idleTimeout)
	if err != nil {
		return replay.Summary{}, err
	}

	summary, runErr := runner.Run(ctx, source)
	cancelErr := source.cancel()

	if runErr != nil {
		if cancelErr != nil {
			logger.Error("cancel replay consumer", "queue", queue, "error", cancelErr)
		}

		return summary, runErr
	}
	if cancelErr != nil {
		return summary, fmt.Errorf("cancel replay consumer for %s: %w", queue, cancelErr)
	}

	return summary, nil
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

// replayActor собирает actor в виде USER@hostname.
func replayActor() string {
	user := strings.TrimSpace(os.Getenv("USER"))
	if user == "" {
		user = "operator"
	}

	hostname, err := os.Hostname()
	if err != nil || strings.TrimSpace(hostname) == "" {
		return user
	}

	return user + "@" + hostname
}

// printSummary печатает итоговые счётчики пакета.
func printSummary(summary replay.Summary) {
	_, _ = fmt.Fprintf(
		os.Stdout,
		"summary scanned=%d replayed=%d skipped=%d filtered=%d dry_run=%d\n",
		summary.Scanned,
		summary.Replayed,
		summary.Skipped,
		summary.Filtered,
		summary.DryRun,
	)
}

// rabbitSource читает одну DLQ с manual ack.
type rabbitSource struct {
	channel     *amqp091.Channel
	deliveries  <-chan amqp091.Delivery
	idleTimeout time.Duration
	tag         string
	current     *amqp091.Delivery
}

// newRabbitSource открывает consumer очереди с уникальным тегом.
func newRabbitSource(
	channel *amqp091.Channel,
	queue string,
	idleTimeout time.Duration,
) (*rabbitSource, error) {
	tag := "notifyhub-replay-" + uuid.NewString()
	deliveries, err := channel.Consume(queue, tag, false, false, false, false, nil)
	if err != nil {
		return nil, fmt.Errorf("consume %q: %w", queue, err)
	}

	return &rabbitSource{
		channel:     channel,
		deliveries:  deliveries,
		idleTimeout: idleTimeout,
		tag:         tag,
	}, nil
}

// Receive ждёт доставку, отмену контекста или истечение idle timeout.
func (s *rabbitSource) Receive(ctx context.Context) (replay.Delivery, error) {
	if err := ctx.Err(); err != nil {
		return replay.Delivery{}, err
	}

	timer := time.NewTimer(s.idleTimeout)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return replay.Delivery{}, ctx.Err()
	case <-timer.C:
		return replay.Delivery{}, replay.ErrNoMessages
	case delivery, ok := <-s.deliveries:
		if !ok {
			return replay.Delivery{}, errors.New("replay source: deliveries channel closed")
		}

		parsed, err := parseDelivery(delivery)
		if err != nil {
			return replay.Delivery{}, err
		}

		s.current = &delivery

		return parsed, nil
	}
}

// Ack подтверждает текущую доставку без requeue.
func (s *rabbitSource) Ack(context.Context) error {
	delivery, err := s.takeCurrent()
	if err != nil {
		return err
	}
	if err := delivery.Ack(false); err != nil {
		return fmt.Errorf("ack delivery: %w", err)
	}

	return nil
}

// Requeue возвращает текущую доставку в DLQ.
func (s *rabbitSource) Requeue(context.Context) error {
	delivery, err := s.takeCurrent()
	if err != nil {
		return err
	}
	if err := delivery.Nack(false, true); err != nil {
		return fmt.Errorf("requeue delivery: %w", err)
	}

	return nil
}

// takeCurrent забирает текущую доставку, запрещая повторный ack или requeue.
func (s *rabbitSource) takeCurrent() (amqp091.Delivery, error) {
	if s.current == nil {
		return amqp091.Delivery{}, errors.New("replay source: no current delivery")
	}

	delivery := *s.current
	s.current = nil

	return delivery, nil
}

// cancel останавливает consumer очереди.
func (s *rabbitSource) cancel() error {
	if s == nil || s.channel == nil || s.tag == "" || s.channel.IsClosed() {
		return nil
	}
	if err := s.channel.Cancel(s.tag, false); err != nil {
		if errors.Is(err, amqp091.ErrClosed) {
			return nil
		}

		return err
	}

	return nil
}

// parseDelivery разбирает тело broker.Message и добирает поля из заголовков.
func parseDelivery(delivery amqp091.Delivery) (replay.Delivery, error) {
	var message broker.Message
	if err := json.Unmarshal(delivery.Body, &message); err != nil {
		return replay.Delivery{}, fmt.Errorf("decode replay message: %w", err)
	}

	messageID := message.MessageID
	if messageID == uuid.Nil {
		parsed, err := parseHeaderUUID(delivery.Headers, broker.HeaderMessageID)
		if err != nil {
			return replay.Delivery{}, err
		}
		messageID = parsed
	}

	notificationID := message.NotificationID
	if notificationID == uuid.Nil {
		parsed, err := parseHeaderUUID(delivery.Headers, broker.HeaderNotificationID)
		if err != nil {
			return replay.Delivery{}, err
		}
		notificationID = parsed
	}

	channel := message.Channel
	if !channel.Valid() {
		channel = notification.Channel(headerString(delivery.Headers, broker.HeaderChannel))
		if !channel.Valid() {
			return replay.Delivery{}, fmt.Errorf("replay message: invalid channel %q", channel)
		}
	}

	attempt := message.Attempt
	if attempt < 1 {
		attempt = headerInt(delivery.Headers, broker.HeaderAttempt)
	}
	if attempt < 1 {
		return replay.Delivery{}, errors.New("replay message: attempt must be positive")
	}

	return replay.Delivery{
		MessageID:      messageID,
		NotificationID: notificationID,
		Channel:        channel,
		Attempt:        attempt,
		LastError:      headerString(delivery.Headers, broker.HeaderLastError),
		Redelivered:    delivery.Redelivered,
	}, nil
}

// parseHeaderUUID читает UUID из заголовка.
func parseHeaderUUID(headers amqp091.Table, name string) (uuid.UUID, error) {
	raw := headerString(headers, name)
	if raw == "" {
		return uuid.Nil, fmt.Errorf("replay message: header %s is required", name)
	}

	parsed, err := uuid.Parse(raw)
	if err != nil {
		return uuid.Nil, fmt.Errorf("replay message: parse header %s: %w", name, err)
	}

	return parsed, nil
}

// headerString возвращает строковое значение заголовка или пустую строку.
func headerString(headers amqp091.Table, name string) string {
	value, ok := headers[name].(string)
	if !ok {
		return ""
	}

	return strings.TrimSpace(value)
}

// headerInt возвращает целочисленное значение заголовка или ноль.
func headerInt(headers amqp091.Table, name string) int {
	switch value := headers[name].(type) {
	case int:
		return value
	case int32:
		return int(value)
	case int64:
		if value < math.MinInt || value > math.MaxInt {
			return 0
		}

		return int(value)
	default:
		return 0
	}
}

var _ replay.DeliverySource = (*rabbitSource)(nil)
