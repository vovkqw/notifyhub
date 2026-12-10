package worker

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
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
	"github.com/vovkqw/notifyhub/internal/provider/email"
	"github.com/vovkqw/notifyhub/internal/provider/webhook"
	"github.com/vovkqw/notifyhub/internal/secretbox"
	"github.com/vovkqw/notifyhub/internal/template"
)

const (
	defaultDeliveryTimeout = 15 * time.Second
	maxErrorBytes          = 1024
	emptyWebhookBody       = "{}"
	redactedValue          = "[REDACTED]"
	workerTracerName       = "github.com/vovkqw/notifyhub/internal/worker"
)

// EmailSender отправляет одно email-сообщение.
type EmailSender interface {
	Send(ctx context.Context, message email.EmailMessage) (email.Result, error)
}

// WebhookSender отправляет одно webhook-сообщение.
type WebhookSender interface {
	Send(ctx context.Context, message webhook.WebhookMessage) (webhook.Result, error)
}

// Publisher публикует сообщение доставки или повтора.
type Publisher interface {
	PublishMessage(ctx context.Context, exchange, routingKey string, message broker.Message, traceparent, lastError string) error
}

// Config - настройки обработчика доставки.
type Config struct {
	DeliveryTimeout  time.Duration
	RetryDelays      []time.Duration
	WebhookSecretKey []byte
	Logger           *slog.Logger
	Metrics          *observability.Metrics
}

// Service доставляет уведомления и сохраняет результаты попыток.
type Service struct {
	repo             Repository
	emailSender      EmailSender
	webhookSender    WebhookSender
	publisher        Publisher
	deliveryTimeout  time.Duration
	retryPlan        *RetryPlan
	webhookSecretKey []byte
	logger           *slog.Logger
	metrics          *observability.Metrics
}

// NewService проверяет зависимости и создаёт обработчик доставки.
func NewService(
	repo Repository,
	emailSender EmailSender,
	webhookSender WebhookSender,
	publisher Publisher,
	cfg Config,
) (*Service, error) {
	if repo == nil {
		return nil, errors.New("worker: repository is nil")
	}
	if emailSender == nil {
		return nil, errors.New("worker: email sender is nil")
	}
	if webhookSender == nil {
		return nil, errors.New("worker: webhook sender is nil")
	}
	if publisher == nil {
		return nil, errors.New("worker: publisher is nil")
	}

	deliveryTimeout := cfg.DeliveryTimeout
	if deliveryTimeout < 0 {
		return nil, errors.New("worker: delivery timeout must not be negative")
	}
	if deliveryTimeout == 0 {
		deliveryTimeout = defaultDeliveryTimeout
	}

	retryPlan, err := NewRetryPlan(cfg.RetryDelays)
	if err != nil {
		return nil, fmt.Errorf("worker: build retry plan: %w", err)
	}

	if len(cfg.WebhookSecretKey) != secretbox.KeySize {
		return nil, fmt.Errorf(
			"worker: %w: webhook secret key length %d, want %d",
			secretbox.ErrInvalidKey,
			len(cfg.WebhookSecretKey),
			secretbox.KeySize,
		)
	}

	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	return &Service{
		repo:             repo,
		emailSender:      emailSender,
		webhookSender:    webhookSender,
		publisher:        publisher,
		deliveryTimeout:  deliveryTimeout,
		retryPlan:        retryPlan,
		webhookSecretKey: bytes.Clone(cfg.WebhookSecretKey),
		logger:           logger,
		metrics:          cfg.Metrics,
	}, nil
}

// Handle обрабатывает одну доставку из очереди.
// При ошибке вызывающий код не должен подтверждать доставку.
func (s *Service) Handle(ctx context.Context, delivery amqp091.Delivery) (outcome broker.Outcome, err error) {
	var span trace.Span

	defer func() {
		recovered := recover()
		if recovered != nil {
			s.metrics.IncWorkerPanic()
			attrs := deliveryLogAttrs(delivery)
			attrs = append(attrs, slog.String("panic_type", fmt.Sprintf("%T", recovered)))
			s.logger.ErrorContext(ctx, "worker delivery panic recovered", attrs...)
			outcome = broker.NackDrop
			err = nil
		}

		if span == nil {
			return
		}
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, truncateError(err.Error()))
		} else if outcome == broker.NackDrop {
			span.SetStatus(codes.Error, "poison delivery")
		}
		span.End()
	}()

	message, decodeErr := decodeDelivery(delivery.Body)
	if decodeErr != nil {
		attrs := deliveryLogAttrs(delivery)
		attrs = append(attrs, slog.String("reason", decodeErr.Error()))
		s.logger.WarnContext(ctx, "worker poison delivery", attrs...)
		return broker.NackDrop, nil
	}

	traceparent := headerString(delivery.Headers, broker.HeaderTraceparent)
	parent := observability.ContextFromTraceparent(ctx, traceparent)
	ctx, span = otel.Tracer(workerTracerName).Start(
		parent,
		"worker.deliver",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("messaging.system", "rabbitmq"),
			attribute.String("messaging.operation", "process"),
			attribute.String("messaging.destination.name", broker.DeliveryQueue(message.Channel)),
			attribute.String("messaging.message.id", message.MessageID.String()),
			attribute.String("notification.id", message.NotificationID.String()),
			attribute.String("delivery.channel", string(message.Channel)),
			attribute.Int("delivery.attempt", message.Attempt),
		),
	)

	acquired, lockErr := s.repo.WithNotificationLock(
		ctx,
		message.NotificationID,
		func(lockCtx context.Context) error {
			return s.deliver(lockCtx, message, traceparent)
		},
	)
	if lockErr != nil {
		return broker.Ack, lockErr
	}
	if !acquired {
		s.metrics.IncWorkerDuplicate(string(message.Channel))
		s.logMessage(ctx, slog.LevelInfo, "worker duplicate delivery skipped", message,
			slog.String("reason", "lock_not_acquired"),
		)
		return broker.Ack, nil
	}

	return broker.Ack, nil
}

// decodeDelivery разбирает тело сообщения и проверяет обязательные поля.
func decodeDelivery(body []byte) (broker.Message, error) {
	var message broker.Message
	if err := json.Unmarshal(body, &message); err != nil {
		return broker.Message{}, fmt.Errorf("invalid message JSON: %w", err)
	}
	switch {
	case message.NotificationID == uuid.Nil:
		return broker.Message{}, errors.New("invalid notification id")
	case message.MessageID == uuid.Nil:
		return broker.Message{}, errors.New("invalid message id")
	case !message.Channel.Valid():
		return broker.Message{}, errors.New("invalid channel")
	case message.Attempt < 1:
		return broker.Message{}, errors.New("invalid attempt")
	}

	return message, nil
}

// deliver выполняет доставку под advisory lock и сохраняет результат попытки.
func (s *Service) deliver(ctx context.Context, message broker.Message, traceparent string) error {
	current, err := s.repo.GetNotification(ctx, message.NotificationID)
	if err != nil {
		if errors.Is(err, notification.ErrNotFound) {
			s.logMessage(ctx, slog.LevelInfo, "worker notification skipped", message,
				slog.String("reason", "notification_not_found"),
			)
			return nil
		}

		return fmt.Errorf("get notification %s: %w", message.NotificationID, err)
	}

	if current.Status == notification.StatusCanceled {
		s.logMessage(ctx, slog.LevelInfo, "worker notification skipped", message,
			slog.String("class", ClassCanceled.String()),
			slog.String("reason", "notification_canceled"),
		)
		return nil
	}
	if current.Status.Terminal() {
		s.logMessage(ctx, slog.LevelInfo, "worker notification skipped", message,
			slog.String("status", string(current.Status)),
			slog.String("reason", "terminal_status"),
		)
		return nil
	}

	attempt, err := s.deliverAttempt(ctx, current, message)
	if err != nil {
		return err
	}
	if attempt.Action == actionCanceled {
		s.logMessage(ctx, slog.LevelInfo, "worker notification skipped", message,
			slog.String("class", attempt.Class.String()),
			slog.String("reason", attempt.Reason),
		)
		return nil
	}

	if !current.Status.CanTransitionTo(attempt.Result.Status) {
		s.logMessage(ctx, slog.LevelInfo, "worker result skipped", message,
			slog.String("from_status", string(current.Status)),
			slog.String("to_status", string(attempt.Result.Status)),
			slog.String("reason", "invalid_transition"),
		)
		return nil
	}

	if err := s.repo.SaveResult(ctx, attempt.Result); err != nil {
		if errors.Is(err, notification.ErrInvalidState) {
			s.logMessage(ctx, slog.LevelInfo, "worker result skipped", message,
				slog.String("status", string(attempt.Result.Status)),
				slog.String("reason", "invalid_state"),
			)
			return nil
		}

		return fmt.Errorf("save result for notification %s: %w", message.NotificationID, err)
	}

	s.metrics.ObserveDelivery(
		string(message.Channel),
		string(attempt.Result.Outcome),
		attempt.Result.Duration,
	)
	s.logAttempt(ctx, message, attempt)

	switch attempt.Action {
	case actionRetry:
		if err := s.publishRetry(ctx, message, attempt, traceparent); err != nil {
			return fmt.Errorf("publish retry for notification %s: %w", message.NotificationID, err)
		}
	case actionDLQ:
		if err := s.publishDLQ(ctx, message, attempt, traceparent); err != nil {
			return fmt.Errorf("publish dlq for notification %s: %w", message.NotificationID, err)
		}
	}

	return nil
}

// attemptAction - действие после сохранения результата попытки.
type attemptAction uint8

const (
	actionNone attemptAction = iota
	actionRetry
	actionDLQ
	actionCanceled
)

// String возвращает имя действия.
func (a attemptAction) String() string {
	switch a {
	case actionNone:
		return "ack"
	case actionRetry:
		return "retry"
	case actionDLQ:
		return "dlq"
	case actionCanceled:
		return "canceled"
	default:
		return "unknown"
	}
}

// deliveryAttempt - сохранённый результат попытки и следующее действие.
type deliveryAttempt struct {
	Result      AttemptResult
	Class       Class
	Reason      string
	Action      attemptAction
	RetryDelay  time.Duration
	NextAttempt int
}

// deliverAttempt выбирает провайдера и классифицирует результат попытки.
func (s *Service) deliverAttempt(
	ctx context.Context,
	current notification.Notification,
	message broker.Message,
) (deliveryAttempt, error) {
	started := time.Now()

	providerStatus, failure := s.deliverProvider(ctx, current, message)
	finished := time.Now()

	result := AttemptResult{
		NotificationID: current.ID,
		AttemptNo:      message.Attempt,
		ProviderStatus: providerStatus,
		Duration:       finished.Sub(started),
		StartedAt:      started,
		FinishedAt:     finished,
	}
	if failure == nil {
		result.Status = notification.StatusDelivered
		result.Outcome = notification.OutcomeSuccess
		return deliveryAttempt{Result: result, Action: actionNone}, nil
	}

	errorText := truncateError(failure.Error())
	if errorText != "" {
		result.Error = &errorText
		result.LastError = &errorText
	}

	class := Classify(failure)

	attempt := deliveryAttempt{
		Result: result,
		Class:  class,
		Reason: failureReason(failure),
	}

	switch class {
	case ClassTransient:
		result.Outcome = notification.OutcomeTransientError
		result.Status = notification.StatusRetrying
		decision, err := s.retryPlan.Plan(message.Attempt)
		if err != nil {
			return deliveryAttempt{}, fmt.Errorf("plan retry for attempt %d: %w", message.Attempt, err)
		}
		if decision.Dead {
			result.Status = notification.StatusDead
			attempt.Action = actionDLQ
		} else {
			attempt.Action = actionRetry
			attempt.RetryDelay = decision.Delay
			attempt.NextAttempt = decision.NextAttempt
		}
	case ClassPermanent:
		result.Outcome = notification.OutcomePermanentError
		result.Status = notification.StatusFailed
		attempt.Action = actionDLQ
	case ClassCanceled:
		attempt.Action = actionCanceled
	default:
		result.Outcome = notification.OutcomePermanentError
		result.Status = notification.StatusFailed
		attempt.Action = actionDLQ
	}

	attempt.Result = result
	return attempt, nil
}

// deliverProvider вызывает провайдера выбранного канала.
func (s *Service) deliverProvider(
	ctx context.Context,
	current notification.Notification,
	message broker.Message,
) (*int32, error) {
	switch message.Channel {
	case notification.ChannelEmail:
		return s.deliverEmail(ctx, current, message)
	case notification.ChannelWebhook:
		return s.deliverWebhook(ctx, current, message)
	default:
		return nil, newPermanentFailure(
			"channel_unsupported",
			fmt.Errorf("unsupported notification channel %q", message.Channel),
		)
	}
}

// deliverEmail рендерит шаблон и вызывает email-провайдера.
func (s *Service) deliverEmail(
	ctx context.Context,
	current notification.Notification,
	deliveryMessage broker.Message,
) (*int32, error) {
	if current.Email == nil || strings.TrimSpace(*current.Email) == "" {
		return nil, newPermanentFailure("email_missing", errors.New("notification email is empty"))
	}
	if current.TemplateSlug == nil || strings.TrimSpace(*current.TemplateSlug) == "" {
		return nil, newPermanentFailure(
			"template_slug_missing",
			errors.New("notification template slug is empty"),
		)
	}

	slug := *current.TemplateSlug
	tpl, err := s.repo.GetTemplate(ctx, slug)
	if err != nil {
		if errors.Is(err, notification.ErrNotFound) {
			return nil, newPermanentFailure(
				"template_not_found",
				fmt.Errorf("template %q not found", slug),
			)
		}

		return nil, newTransientFailure("database_error", fmt.Errorf("get template %q: %w", slug, err))
	}

	payload := make(map[string]any)
	if len(bytes.TrimSpace(current.Payload)) > 0 {
		if err := json.Unmarshal(current.Payload, &payload); err != nil {
			return nil, newPermanentFailure(
				"payload_invalid",
				fmt.Errorf("decode payload: %w", err),
			)
		}
	}

	data := template.BuildData(payload, current.ID, *current.Email)
	rendered, err := template.Render(tpl.Subject, tpl.Body, data)
	if err != nil {
		return nil, newPermanentFailure("template_render", fmt.Errorf("render template: %w", err))
	}

	message := email.EmailMessage{
		To:             *current.Email,
		Subject:        rendered.Subject,
		TextBody:       rendered.Body,
		NotificationID: current.ID,
		MessageID:      email.NewMessageID(deliveryMessage.MessageID),
	}

	providerCtx, cancel := context.WithTimeout(ctx, s.deliveryTimeout)
	defer cancel()

	result, sendErr := s.emailSender.Send(providerCtx, message)
	providerStatus := statusPointer(result.ProviderStatus)
	if sendErr == nil {
		return providerStatus, nil
	}

	errorText := redactSensitive(
		sendErr.Error(),
		message.TextBody,
		message.Subject,
		message.To,
		string(current.Payload),
	)

	failure := newProviderFailure(sendErr, errorText)
	s.metrics.IncProviderError(string(notification.ChannelEmail), providerErrorClass(failure))

	return providerStatus, failure
}

// deliverWebhook расшифровывает секрет endpoint и вызывает webhook-провайдера.
func (s *Service) deliverWebhook(
	ctx context.Context,
	current notification.Notification,
	deliveryMessage broker.Message,
) (*int32, error) {
	if current.WebhookEndpointID == nil {
		return nil, newPermanentFailure(
			"webhook_endpoint_missing",
			errors.New("notification webhook endpoint is empty"),
		)
	}

	endpointID := *current.WebhookEndpointID
	endpoint, err := s.repo.GetWebhookEndpoint(ctx, endpointID)
	if err != nil {
		if errors.Is(err, notification.ErrNotFound) {
			return nil, newPermanentFailure(
				"webhook_endpoint_not_found",
				fmt.Errorf("webhook endpoint %s not found", endpointID),
			)
		}

		return nil, newTransientFailure(
			"database_error",
			fmt.Errorf("get webhook endpoint %s: %w", endpointID, err),
		)
	}
	if !endpoint.Enabled {
		return nil, newPermanentFailure(
			"webhook_endpoint_disabled",
			fmt.Errorf("webhook endpoint %s is disabled", endpointID),
		)
	}

	secretBytes, err := secretbox.Open(
		s.webhookSecretKey,
		endpoint.SecretNonce,
		endpoint.SecretCiphertext,
		endpoint.ID[:],
	)
	if err != nil {
		return nil, newPermanentFailure(
			"webhook_secret_decrypt",
			fmt.Errorf("decrypt webhook secret: %w", err),
		)
	}
	// API выдаёт секрет в base64url без padding, эту строку получатель использует как ключ HMAC.
	secret := []byte(base64.RawURLEncoding.EncodeToString(secretBytes))

	body := bytes.Clone(current.Payload)
	if len(bytes.TrimSpace(body)) == 0 {
		body = []byte(emptyWebhookBody)
	}
	if !json.Valid(body) {
		return nil, newPermanentFailure("payload_invalid", errors.New("webhook payload is not valid JSON"))
	}

	message := webhook.WebhookMessage{
		EndpointID:     endpoint.ID,
		URL:            endpoint.URL,
		Secret:         secret,
		Body:           body,
		MessageID:      deliveryMessage.MessageID,
		Attempt:        deliveryMessage.Attempt,
		NotificationID: current.ID,
	}

	providerCtx, cancel := context.WithTimeout(ctx, s.deliveryTimeout)
	defer cancel()

	result, sendErr := s.webhookSender.Send(providerCtx, message)
	providerStatus := statusPointer(result.ProviderStatus)
	if sendErr == nil {
		return providerStatus, nil
	}

	errorText := redactSensitive(
		sendErr.Error(),
		string(secret),
		string(secretBytes),
		hex.EncodeToString(secret),
		hex.EncodeToString(secretBytes),
		string(body),
		string(current.Payload),
	)

	failure := newProviderFailure(sendErr, errorText)
	s.metrics.IncProviderError(string(notification.ChannelWebhook), providerErrorClass(failure))

	return providerStatus, failure
}

// publishRetry публикует сообщение повтора после успешного сохранения попытки.
func (s *Service) publishRetry(
	ctx context.Context,
	message broker.Message,
	attempt deliveryAttempt,
	traceparent string,
) error {
	retry := broker.Message{
		Version:        broker.MessageVersion,
		MessageID:      message.MessageID,
		NotificationID: message.NotificationID,
		Channel:        message.Channel,
		Attempt:        attempt.NextAttempt,
	}

	lastError := ""
	if attempt.Result.LastError != nil {
		lastError = truncateHeaderError(*attempt.Result.LastError)
	}

	publishTraceparent := observability.TraceparentFromContext(ctx)
	if publishTraceparent == "" {
		publishTraceparent = traceparent
	}

	if err := s.publisher.PublishMessage(
		ctx,
		broker.ExchangeRetry,
		broker.RetryRoutingKey(message.Channel, attempt.RetryDelay),
		retry,
		publishTraceparent,
		lastError,
	); err != nil {
		return fmt.Errorf(
			"publish retry %s attempt %d: %w",
			message.Channel,
			attempt.NextAttempt,
			err,
		)
	}

	s.metrics.IncRetryScheduled(string(message.Channel))
	s.logMessage(ctx, slog.LevelInfo, "worker retry scheduled", message,
		slog.Int("next_attempt", attempt.NextAttempt),
		slog.Int64("delay_ms", attempt.RetryDelay.Milliseconds()),
		slog.String("reason", attempt.Reason),
	)

	return nil
}

// publishDLQ публикует сообщение в DLQ после успешного сохранения попытки.
func (s *Service) publishDLQ(
	ctx context.Context,
	message broker.Message,
	attempt deliveryAttempt,
	traceparent string,
) error {
	dlq := broker.Message{
		Version:        broker.MessageVersion,
		MessageID:      message.MessageID,
		NotificationID: message.NotificationID,
		Channel:        message.Channel,
		Attempt:        attempt.Result.AttemptNo,
	}

	lastError := ""
	if attempt.Result.LastError != nil {
		lastError = truncateHeaderError(*attempt.Result.LastError)
	}

	publishTraceparent := observability.TraceparentFromContext(ctx)
	if publishTraceparent == "" {
		publishTraceparent = traceparent
	}

	if err := s.publisher.PublishMessage(
		ctx,
		broker.ExchangeDLX,
		string(message.Channel),
		dlq,
		publishTraceparent,
		lastError,
	); err != nil {
		return fmt.Errorf(
			"publish dlq %s attempt %d: %w",
			message.Channel,
			attempt.Result.AttemptNo,
			err,
		)
	}

	s.metrics.IncDLQ(string(message.Channel))
	s.logMessage(ctx, slog.LevelInfo, "worker delivery sent to dlq", message,
		slog.String("class", attempt.Class.String()),
		slog.String("reason", attempt.Reason),
		slog.String("status", string(attempt.Result.Status)),
	)

	return nil
}

// providerErrorClass возвращает метку класса ошибки провайдера.
func providerErrorClass(err error) string {
	if Classify(err) == ClassPermanent {
		return ClassPermanent.String()
	}

	return ClassTransient.String()
}

// statusPointer преобразует статус провайдера в указатель.
func statusPointer(status int) *int32 {
	value := int32(status) //nolint:gosec // HTTP и SMTP коды помещаются в int32
	return &value
}

// redactSensitive удаляет чувствительные значения из текста ошибки.
func redactSensitive(text string, values ...string) string {
	for _, value := range values {
		if value == "" {
			continue
		}
		text = strings.ReplaceAll(text, value, redactedValue)
		if trimmed := strings.TrimSpace(value); trimmed != "" && trimmed != value {
			text = strings.ReplaceAll(text, trimmed, redactedValue)
		}
	}

	return text
}

// truncateError очищает и ограничивает текст ошибки одним кибибайтом.
func truncateError(text string) string {
	text = strings.NewReplacer("\r", " ", "\n", " ").Replace(text)
	text = strings.TrimSpace(text)
	if len(text) <= maxErrorBytes {
		return text
	}

	text = text[:maxErrorBytes]
	if !utf8.ValidString(text) {
		text = strings.ToValidUTF8(text, "")
	}

	return text
}

// logMessage пишет событие с метаданными сообщения.
func (s *Service) logMessage(
	ctx context.Context,
	level slog.Level,
	text string,
	message broker.Message,
	extra ...any,
) {
	attrs := messageLogAttrs(message)
	attrs = append(attrs, extra...)
	s.logger.Log(ctx, level, text, attrs...)
}

// logAttempt пишет итог сохранённой попытки без тела и секретов.
func (s *Service) logAttempt(ctx context.Context, message broker.Message, attempt deliveryAttempt) {
	attrs := messageLogAttrs(message)
	attrs = append(
		attrs,
		slog.String("outcome", string(attempt.Result.Outcome)),
		slog.String("status", string(attempt.Result.Status)),
		slog.String("action", attempt.Action.String()),
		slog.Int64("duration_ms", attempt.Result.Duration.Milliseconds()),
	)
	if attempt.Result.ProviderStatus != nil {
		attrs = append(attrs, slog.Int("provider_status", int(*attempt.Result.ProviderStatus)))
	}
	if attempt.Result.Outcome != notification.OutcomeSuccess {
		attrs = append(attrs,
			slog.String("class", attempt.Class.String()),
			slog.String("reason", attempt.Reason),
		)
	}
	if attempt.Result.Error != nil {
		attrs = append(attrs, slog.String("error", *attempt.Result.Error))
	}

	level := slog.LevelInfo
	if attempt.Result.Outcome != notification.OutcomeSuccess {
		level = slog.LevelWarn
	}
	s.logger.Log(ctx, level, "worker delivery attempt", attrs...)
}

// messageLogAttrs собирает безопасные поля сообщения.
func messageLogAttrs(message broker.Message) []any {
	return []any{
		slog.String("notification_id", message.NotificationID.String()),
		slog.String("message_id", message.MessageID.String()),
		slog.String("channel", string(message.Channel)),
		slog.Int("attempt", message.Attempt),
	}
}

// deliveryLogAttrs собирает метаданные доставки без тела и произвольных headers.
func deliveryLogAttrs(delivery amqp091.Delivery) []any {
	messageID := headerString(delivery.Headers, broker.HeaderMessageID)
	if messageID == "" {
		messageID = delivery.MessageId
	}

	attempt := 0
	switch value := delivery.Headers[broker.HeaderAttempt].(type) {
	case int32:
		attempt = int(value)
	case int:
		attempt = value
	}

	return []any{
		slog.String("notification_id", headerString(delivery.Headers, broker.HeaderNotificationID)),
		slog.String("message_id", messageID),
		slog.String("channel", headerString(delivery.Headers, broker.HeaderChannel)),
		slog.Int("attempt", attempt),
	}
}

// headerString возвращает строковое значение AMQP-заголовка.
func headerString(headers amqp091.Table, key string) string {
	switch value := headers[key].(type) {
	case string:
		return value
	case []byte:
		return string(value)
	default:
		return ""
	}
}
