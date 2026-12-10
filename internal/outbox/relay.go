package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/vovkqw/notifyhub/internal/broker"
	"github.com/vovkqw/notifyhub/internal/notification"
	"github.com/vovkqw/notifyhub/internal/observability"
)

const (
	defaultRelayBatchSize    = 50
	defaultRelayPollInterval = time.Second
	defaultPublishTimeout    = 15 * time.Second
	defaultStatsInterval     = 5 * time.Second

	defaultMarkTimeout    = 5 * time.Second
	defaultBackoffBase    = time.Second
	defaultBackoffMax     = time.Minute
	defaultJitterMax      = 500 * time.Millisecond
	maxLastErrorLength    = 512
	eventTypeDelivery     = "delivery"
	eventTypeRetry        = "retry"
	eventTypeDLQ          = "dlq"
	jsonContentType       = "application/json"
	retryRoutingKeyPrefix = "retry."
	outboxTracerName      = "github.com/vovkqw/notifyhub/internal/outbox"
	outboxPublishSpanName = "outbox.publish"
)

// Publisher - контракт публикации сообщений в RabbitMQ.
type Publisher interface {
	Publish(ctx context.Context, exchange, routingKey string, publishing amqp091.Publishing) error
}

// RelayConfig настраивает relay outbox.
type RelayConfig struct {
	RelayID        string
	BatchSize      int
	PollInterval   time.Duration
	PublishTimeout time.Duration
	Logger         *slog.Logger
	Metrics        *observability.Metrics
}

// BatchResult - итог обработки одной пачки событий.
type BatchResult struct {
	Claimed   int
	Published int
	Failed    int
}

// Relay публикует события outbox в RabbitMQ.
type Relay struct {
	repo           Repository
	publisher      Publisher
	relayID        string
	batchSize      int
	pollInterval   time.Duration
	publishTimeout time.Duration
	logger         *slog.Logger
	metrics        *observability.Metrics

	now           func() time.Time
	statsInterval time.Duration
	lastStats     time.Time
	markTimeout   time.Duration
	backoffBase   time.Duration
	backoffMax    time.Duration
	jitter        func() time.Duration
}

// NewRelay собирает relay и применяет значения по умолчанию.
func NewRelay(repo Repository, publisher Publisher, cfg RelayConfig) (*Relay, error) {
	if repo == nil {
		return nil, errors.New("outbox relay: repository is required")
	}
	if publisher == nil {
		return nil, errors.New("outbox relay: publisher is required")
	}
	if strings.TrimSpace(cfg.RelayID) == "" {
		return nil, errors.New("outbox relay: relay ID is required")
	}

	batchSize := cfg.BatchSize
	if batchSize < 0 {
		return nil, errors.New("outbox relay: batch size must be positive")
	}
	if batchSize == 0 {
		batchSize = defaultRelayBatchSize
	}

	pollInterval := cfg.PollInterval
	if pollInterval < 0 {
		return nil, errors.New("outbox relay: poll interval must be positive")
	}
	if pollInterval == 0 {
		pollInterval = defaultRelayPollInterval
	}

	publishTimeout := cfg.PublishTimeout
	if publishTimeout < 0 {
		return nil, errors.New("outbox relay: publish timeout must be positive")
	}
	if publishTimeout == 0 {
		publishTimeout = defaultPublishTimeout
	}

	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	return &Relay{
		repo:           repo,
		publisher:      publisher,
		relayID:        cfg.RelayID,
		batchSize:      batchSize,
		pollInterval:   pollInterval,
		publishTimeout: publishTimeout,
		logger:         logger,
		metrics:        cfg.Metrics,
		now:            time.Now,
		statsInterval:  defaultStatsInterval,
		markTimeout:    defaultMarkTimeout,
		backoffBase:    defaultBackoffBase,
		backoffMax:     defaultBackoffMax,
		jitter:         defaultJitter,
	}, nil
}

// NewRelayID строит идентификатор экземпляра relay: hostname-pid-uuid.
func NewRelayID() (string, error) {
	hostname, err := os.Hostname()
	if err != nil {
		return "", fmt.Errorf("get hostname: %w", err)
	}

	return fmt.Sprintf("%s-%d-%s", hostname, os.Getpid(), uuid.NewString()), nil
}

// RunOnce забирает одну пачку событий, публикует её и обновляет метрики.
func (r *Relay) RunOnce(ctx context.Context) (BatchResult, error) {
	events, err := r.repo.Claim(ctx, r.relayID, r.batchSize)
	if err != nil {
		return BatchResult{}, fmt.Errorf("claim outbox events: %w", err)
	}

	result := r.processEvents(ctx, events)
	if err := r.updateStats(ctx); err != nil {
		return result, err
	}

	return result, nil
}

// Run публикует события до отмены ctx. Ошибки claim логируются и не
// завершают цикл, чтобы relay переживал временную недоступность БД.
func (r *Relay) Run(ctx context.Context) error {
	for {
		if ctx.Err() != nil {
			return nil
		}

		events, err := r.repo.Claim(ctx, r.relayID, r.batchSize)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			r.logger.Error("claim outbox events", "error", err)
			if !sleepContext(ctx, r.pollInterval) {
				return nil
			}
			continue
		}

		if len(events) > 0 {
			// Текущая пачка завершается даже после SIGTERM: отменяем только
			// ожидание следующей итерации, а не публикацию уже взятых событий.
			result := r.processEvents(context.WithoutCancel(ctx), events)
			r.logger.Info(
				"outbox batch processed",
				"claimed", result.Claimed,
				"published", result.Published,
				"failed", result.Failed,
			)
		}

		if err := r.updateStats(ctx); err != nil && ctx.Err() == nil {
			r.logger.Error("update outbox stats", "error", err)
		}

		if ctx.Err() != nil {
			return nil
		}
		if len(events) == 0 {
			if !sleepContext(ctx, r.pollInterval) {
				return nil
			}
		}
	}
}

// processEvents обрабатывает все события пачки, не останавливаясь на ошибках
// отдельных событий.
func (r *Relay) processEvents(ctx context.Context, events []notification.OutboxEvent) BatchResult {
	result := BatchResult{Claimed: len(events)}
	for _, event := range events {
		if r.processEvent(ctx, event) {
			result.Published++
			continue
		}
		result.Failed++
	}

	return result
}

// processEvent публикует одно событие. true означает успешную публикацию;
// ошибки фиксации результата в БД логируются и не меняют это значение.
func (r *Relay) processEvent(ctx context.Context, event notification.OutboxEvent) bool {
	traceparent := textValue(event.TraceParent)
	parentCtx := observability.ContextFromTraceparent(ctx, traceparent)

	spanCtx, span := otel.Tracer(outboxTracerName).Start(
		parentCtx,
		outboxPublishSpanName,
		trace.WithSpanKind(trace.SpanKindProducer),
	)

	route, err := routeEvent(event)
	notificationID := event.AggregateID
	if err == nil && route.message.NotificationID != uuid.Nil {
		notificationID = route.message.NotificationID
	}

	attrs := []any{
		slog.Int64("outbox_id", event.ID),
		slog.String("message_id", event.MessageID.String()),
		slog.String("notification_id", notificationID.String()),
		slog.String("event_type", event.EventType),
		slog.Int("attempt", event.Attempts+1),
	}
	if span.SpanContext().IsValid() {
		attrs = append(attrs, slog.String("trace_id", span.SpanContext().TraceID().String()))
	}

	span.SetAttributes(
		attribute.String("messaging.system", "rabbitmq"),
		attribute.String("messaging.operation", "publish"),
		attribute.Int64("outbox.id", event.ID),
		attribute.String("outbox.event_type", event.EventType),
		attribute.String("messaging.message.id", event.MessageID.String()),
		attribute.String("notification.id", notificationID.String()),
		attribute.Int("delivery.attempt", event.Attempts+1),
	)

	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		span.End()
		r.failEvent(ctx, event, err, attrs)
		return false
	}

	span.SetAttributes(
		attribute.String("messaging.destination.name", route.exchange),
		attribute.String("messaging.destination.routing_key", route.routingKey),
		attribute.String("delivery.channel", string(route.message.Channel)),
	)

	headers := route.message.Headers("", route.lastError)
	carrier := broker.AMQPCarrier(headers)
	otel.GetTextMapPropagator().Inject(spanCtx, carrier)
	if carrier.Get(broker.HeaderTraceparent) == "" && traceparent != "" {
		carrier.Set(broker.HeaderTraceparent, traceparent)
	}

	publishCtx, cancel := context.WithTimeout(ctx, r.publishTimeout)
	err = r.publisher.Publish(publishCtx, route.exchange, route.routingKey, amqp091.Publishing{
		ContentType: jsonContentType,
		MessageId:   event.MessageID.String(),
		Headers:     headers,
		Body:        event.Payload,
	})
	cancel()
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		span.End()
		r.failEvent(ctx, event, err, attrs)
		return false
	}
	span.SetStatus(codes.Ok, "")
	span.End()

	markCtx, cancel := context.WithTimeout(ctx, r.markTimeout)
	markErr := r.repo.MarkPublished(markCtx, event)
	cancel()
	if markErr != nil {
		r.logger.Error("mark outbox event published", withResult(attrs, "mark_error")...)
	}

	r.metrics.IncOutboxPublished("success")
	r.logger.Info("outbox event published", withResult(attrs, "success")...)

	return true
}

// failEvent планирует повтор события с экспоненциальным backoff и джиттером.
func (r *Relay) failEvent(ctx context.Context, event notification.OutboxEvent, publishErr error, attrs []any) {
	attempts := event.Attempts + 1
	availableAt := r.now().Add(r.retryDelay(attempts))
	lastError := truncateLastError(publishErr.Error())

	markCtx, cancel := context.WithTimeout(ctx, r.markTimeout)
	markErr := r.repo.MarkFailed(markCtx, event.ID, lastError, availableAt)
	cancel()
	if markErr != nil {
		r.logger.Error("mark outbox event failed", withResult(attrs, "mark_error")...)
	}

	r.metrics.IncOutboxPublished("error")
	r.logger.Warn("outbox event publish failed", withResult(attrs, "error")...)
}

// retryDelay возвращает min(2^attempts * base, max) + jitter.
func (r *Relay) retryDelay(attempts int) time.Duration {
	if attempts < 1 {
		attempts = 1
	}

	delay := r.backoffBase
	for i := 0; i < attempts; i++ {
		if delay >= r.backoffMax {
			delay = r.backoffMax
			break
		}
		delay *= 2
	}
	if delay > r.backoffMax {
		delay = r.backoffMax
	}

	return delay + r.jitter()
}

// updateStats обновляет gauge-метрики из репозитория не чаще раза в statsInterval:
// запрос возраста самого старого события заметно дороже обычного опроса,
// поэтому при частом polling статистика обновляется по троттлингу.
func (r *Relay) updateStats(ctx context.Context) error {
	now := r.now()
	if !r.lastStats.IsZero() && now.Sub(r.lastStats) < r.statsInterval {
		return nil
	}

	stats, err := r.repo.Stats(ctx)
	if err != nil {
		return fmt.Errorf("get outbox stats: %w", err)
	}

	r.metrics.SetOutboxStats(stats.Pending, stats.OldestAge)
	r.lastStats = now

	return nil
}

// publishRoute - выбранные exchange, routing key и метаданные события.
type publishRoute struct {
	exchange   string
	routingKey string
	message    broker.Message
	lastError  string
}

// delayLabel принимает метку задержки строкой или длительность в наносекундах
// числом и нормализует её к формату имени retry-очереди.
type delayLabel string

// UnmarshalJSON разбирает delay как строку или числовую длительность.
func (d *delayLabel) UnmarshalJSON(data []byte) error {
	var text string
	if err := json.Unmarshal(data, &text); err == nil {
		*d = delayLabel(strings.TrimSpace(text))
		return nil
	}

	var nanos int64
	if err := json.Unmarshal(data, &nanos); err == nil && nanos > 0 {
		*d = delayLabel(broker.DelayLabel(time.Duration(nanos)))
		return nil
	}

	return fmt.Errorf("invalid delay %s", data)
}

// outboxEnvelope - payload события outbox с необязательными полями retry.
type outboxEnvelope struct {
	broker.Message
	Delay     delayLabel `json:"delay"`
	LastError string     `json:"last_error"`
}

// routeEvent разбирает payload и выбирает маршрут публикации по event_type.
func routeEvent(event notification.OutboxEvent) (publishRoute, error) {
	var envelope outboxEnvelope
	if err := json.Unmarshal(event.Payload, &envelope); err != nil {
		return publishRoute{}, fmt.Errorf("decode outbox payload: %w", err)
	}
	if !envelope.Channel.Valid() {
		return publishRoute{}, fmt.Errorf("outbox payload has invalid channel %q", envelope.Channel)
	}

	route := publishRoute{
		message:   envelope.Message,
		lastError: envelope.LastError,
	}
	if route.message.MessageID == uuid.Nil {
		route.message.MessageID = event.MessageID
	}
	if route.message.NotificationID == uuid.Nil {
		route.message.NotificationID = event.AggregateID
	}
	channel := string(envelope.Channel)

	switch event.EventType {
	case eventTypeDelivery:
		route.exchange = broker.ExchangeDelivery
		route.routingKey = channel
	case eventTypeRetry:
		delay := strings.TrimSpace(string(envelope.Delay))
		if delay == "" {
			return publishRoute{}, errors.New("outbox retry payload is missing delay")
		}
		route.exchange = broker.ExchangeRetry
		route.routingKey = retryRoutingKeyPrefix + channel + "." + delay
	case eventTypeDLQ:
		route.exchange = broker.ExchangeDLX
		route.routingKey = channel
	default:
		return publishRoute{}, fmt.Errorf("unsupported outbox event type %q", event.EventType)
	}

	return route, nil
}

// truncateLastError ограничивает текст ошибки 512 байтами, не разрывая руну.
func truncateLastError(message string) string {
	if len(message) <= maxLastErrorLength {
		return message
	}

	truncated := message[:maxLastErrorLength]
	for len(truncated) > 0 && !utf8.ValidString(truncated) {
		truncated = truncated[:len(truncated)-1]
	}

	return truncated
}

// withResult добавляет к атрибутам лога результат обработки.
func withResult(attrs []any, result string) []any {
	out := make([]any, 0, len(attrs)+1)
	out = append(out, attrs...)

	return append(out, slog.String("result", result))
}

// defaultJitter возвращает случайную задержку в диапазоне [0, 500ms].
func defaultJitter() time.Duration {
	//nolint:gosec // jitter не требует криптостойкости
	return time.Duration(rand.Int64N(int64(defaultJitterMax) + 1))
}

// sleepContext ждёт d или отмены ctx. false означает отмену.
func sleepContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// textValue разыменовывает необязательную строку.
func textValue(value *string) string {
	if value == nil {
		return ""
	}

	return *value
}
