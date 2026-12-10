package webhook

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	webhookguard "github.com/vovkqw/notifyhub/internal/webhook"
)

const tracerName = "github.com/vovkqw/notifyhub/internal/provider/webhook"

// NewSender проверяет конфигурацию и создаёт HTTP-отправителя.
func NewSender(cfg Config) (*HTTPSender, error) {
	timeout := cfg.Timeout
	if timeout == 0 {
		timeout = DefaultTimeout
	}
	if timeout < 0 {
		return nil, fmt.Errorf("webhook sender: timeout must not be negative")
	}

	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	guard := webhookguard.NewGuard(cfg.AllowPrivate, cfg.Resolver, logger)
	transport := cfg.Transport
	if transport == nil {
		transport = guard.Transport()
	}

	sender := &HTTPSender{
		client: &http.Client{
			Timeout:   timeout,
			Transport: transport,
		},
		logger: logger,
		guard:  guard,
		now:    time.Now,
	}
	sender.client.CheckRedirect = sender.checkRedirect
	return sender, nil
}

// Send отправляет одно webhook-сообщение и возвращает статус провайдера.
func (s *HTTPSender) Send(ctx context.Context, message WebhookMessage) (result Result, err error) {
	started := time.Now()

	ctx, span := otel.Tracer(tracerName).Start(
		ctx,
		"provider.webhook",
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(webhookSpanAttributes(message.URL)...),
	)
	defer func() {
		if result.ProviderStatus > 0 {
			span.SetAttributes(attribute.Int("http.response.status_code", result.ProviderStatus))
		}
		if err != nil {
			text := webhookSpanErrorText(err)
			span.RecordError(errors.New(text))
			span.SetStatus(codes.Error, text)
		}
		span.End()
	}()

	if err := validateMessage(message, s.guard); err != nil {
		result = Result{Duration: time.Since(started)}
		sendErr := &ProviderError{Class: Permanent, Message: safeErrorText(err), Cause: err}
		s.log(ctx, message, result, sendErr, "")
		return result, sendErr
	}

	timestamp := strconv.FormatInt(s.now().UTC().Unix(), 10)
	signature := Signature(message.Secret, timestamp, message.Body)

	request, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		message.URL,
		bytes.NewReader(message.Body),
	)
	if err != nil {
		result = Result{Duration: time.Since(started)}
		sendErr := &ProviderError{Class: Permanent, Message: safeErrorText(err), Cause: err}
		s.log(ctx, message, result, sendErr, signature)
		return result, sendErr
	}

	request.Header.Set("Content-Type", "application/json")
	request.Header.Set(HeaderDelivery, message.MessageID.String())
	request.Header.Set(HeaderTimestamp, timestamp)
	request.Header.Set(HeaderSignature, signature)
	request.Header.Set(HeaderAttempt, strconv.Itoa(message.Attempt))

	//nolint:gosec // URL проверен: только http/https с непустым хостом.
	response, err := s.client.Do(request)
	if err != nil {
		if response != nil && response.Body != nil {
			_ = response.Body.Close()
		}
		result = Result{Duration: time.Since(started)}
		sendErr := &ProviderError{
			Class:   ClassifyError(err),
			Message: safeErrorText(err),
			Cause:   err,
		}
		s.log(ctx, message, result, sendErr, signature)
		return result, sendErr
	}
	defer func() {
		_ = response.Body.Close()
	}()

	body, readErr := io.ReadAll(io.LimitReader(response.Body, MaxResponseBytes))
	result = Result{ProviderStatus: response.StatusCode, Duration: time.Since(started)}
	if readErr != nil {
		sendErr := &ProviderError{
			Class:      Transient,
			StatusCode: response.StatusCode,
			Message:    safeErrorText(readErr),
			Cause:      readErr,
		}
		s.log(ctx, message, result, sendErr, signature)
		return result, sendErr
	}

	if response.StatusCode >= 200 && response.StatusCode <= 299 {
		s.log(ctx, message, result, nil, signature)
		return result, nil
	}

	errorMessage := string(body)
	if len(errorMessage) > maxErrorMessage {
		errorMessage = errorMessage[:maxErrorMessage]
	}
	sendErr := &ProviderError{
		Class:      ClassifyStatus(response.StatusCode),
		StatusCode: response.StatusCode,
		Message:    errorMessage,
	}
	s.log(ctx, message, result, sendErr, signature)
	return result, sendErr
}

// webhookSpanAttributes собирает безопасные атрибуты спана без пути, query и заголовков.
func webhookSpanAttributes(rawURL string) []attribute.KeyValue {
	attrs := []attribute.KeyValue{
		attribute.String("http.request.method", http.MethodPost),
	}

	parsed, err := url.Parse(rawURL)
	if err != nil {
		return attrs
	}
	if host := parsed.Hostname(); host != "" {
		attrs = append(attrs, attribute.String("server.address", host))
	}
	if port := webhookSpanPort(parsed); port > 0 {
		attrs = append(attrs, attribute.Int("server.port", port))
	}

	return attrs
}

// webhookSpanPort возвращает порт URL или стандартный порт схемы.
func webhookSpanPort(parsed *url.URL) int {
	if value := parsed.Port(); value != "" {
		port, err := strconv.Atoi(value)
		if err == nil && port > 0 && port <= 65535 {
			return port
		}
		return 0
	}

	switch strings.ToLower(parsed.Scheme) {
	case "http":
		return 80
	case "https":
		return 443
	default:
		return 0
	}
}

// webhookSpanErrorText возвращает безопасный текст ошибки только с классом и статусом.
func webhookSpanErrorText(err error) string {
	class := classLabel(ClassifyError(err))
	var providerErr *ProviderError
	if errors.As(err, &providerErr) && providerErr.StatusCode > 0 {
		return fmt.Sprintf("webhook send failed: class=%s status=%d", class, providerErr.StatusCode)
	}

	return fmt.Sprintf("webhook send failed: class=%s", class)
}

// validateMessage проверяет URL, секрет, ID сообщения и тело.
func validateMessage(message WebhookMessage, guard *webhookguard.Guard) error {
	parsed, err := url.Parse(message.URL)
	if err != nil {
		return fmt.Errorf("%w: invalid URL: %v", ErrInvalidMessage, err)
	}
	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		return fmt.Errorf("%w: URL scheme must be http or https", ErrInvalidMessage)
	}
	if parsed.Host == "" {
		return fmt.Errorf("%w: URL host is empty", ErrInvalidMessage)
	}
	if parsed.User != nil {
		return fmt.Errorf("%w: URL must not contain userinfo", ErrInvalidMessage)
	}
	if len(message.Secret) == 0 {
		return fmt.Errorf("%w: secret is empty", ErrInvalidMessage)
	}
	if message.MessageID == uuid.Nil {
		return fmt.Errorf("%w: message ID is empty", ErrInvalidMessage)
	}
	if len(message.Body) == 0 {
		return fmt.Errorf("%w: body is empty", ErrInvalidMessage)
	}
	if err := guard.ValidateURL(message.URL); err != nil {
		return err
	}
	return nil
}

// checkRedirect разрешает POST-перенаправления только на тот же хост до MaxRedirects.
func (s *HTTPSender) checkRedirect(request *http.Request, via []*http.Request) error {
	if len(via) > MaxRedirects {
		return fmt.Errorf("%w: more than %d redirects", ErrRedirect, MaxRedirects)
	}
	if len(via) == 0 {
		return nil
	}
	if request.Method != http.MethodPost {
		return fmt.Errorf("%w: method changed to %s", ErrRedirect, request.Method)
	}
	original := via[0].URL
	if !strings.EqualFold(original.Host, request.URL.Host) {
		return fmt.Errorf(
			"%w: host changed from %s to %s",
			ErrRedirect,
			original.Host,
			request.URL.Host,
		)
	}
	return nil
}

// log пишет одно событие доставки без секрета, подписи и тела.
func (s *HTTPSender) log(
	ctx context.Context,
	message WebhookMessage,
	result Result,
	sendErr *ProviderError,
	signature string,
) {
	logger := s.logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	attrs := []any{
		slog.String("endpoint_id", message.EndpointID.String()),
		slog.String("notification_id", message.NotificationID.String()),
		slog.String("message_id", message.MessageID.String()),
		slog.Int("attempt", message.Attempt),
		slog.Int("provider_status", result.ProviderStatus),
		slog.Int64("duration_ms", result.Duration.Milliseconds()),
	}
	if sendErr == nil {
		logger.InfoContext(ctx, "webhook sent", attrs...)
		return
	}

	attrs = append(
		attrs,
		slog.String("class", classLabel(sendErr.Class)),
		slog.String("error", redactError(sendErr, message, signature)),
	)
	logger.WarnContext(ctx, "webhook delivery failed", attrs...)
}

// classLabel возвращает текстовое имя класса ошибки.
func classLabel(class Class) string {
	if class == Permanent {
		return "permanent"
	}
	return "transient"
}

// redactError убирает из текста ошибки секрет, подпись и тело.
func redactError(err error, message WebhookMessage, signature string) string {
	if err == nil {
		return ""
	}
	text := err.Error()
	values := []string{
		string(message.Secret),
		hex.EncodeToString(message.Secret),
		signature,
		string(message.Body),
	}
	for _, value := range values {
		if value == "" {
			continue
		}
		text = strings.ReplaceAll(text, value, "[REDACTED]")
	}
	return sanitizeErrorText(text)
}

// safeErrorText возвращает текст ошибки без управляющих символов.
func safeErrorText(err error) string {
	if err == nil {
		return ""
	}
	return sanitizeErrorText(err.Error())
}

// sanitizeErrorText убирает переводы строк из текста ошибки.
func sanitizeErrorText(text string) string {
	return strings.TrimSpace(strings.NewReplacer("\r", " ", "\n", " ").Replace(text))
}
