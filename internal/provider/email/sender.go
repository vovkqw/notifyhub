// Package email реализует отправку текстовых писем через SMTP.
package email

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	netmail "net/mail"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/wneessen/go-mail"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const (
	tlsModeNone     = "none"
	tlsModeStartTLS = "starttls"
	tlsModeTLS      = "tls"
	successStatus   = 250
	tracerName      = "github.com/vovkqw/notifyhub/internal/provider/email"
)

// Config - настройки SMTP-отправителя.
type Config struct {
	Addr    string
	From    string
	TLS     string
	Timeout time.Duration
	Logger  *slog.Logger
}

// MailSender отправляет письма через SMTP.
type MailSender struct {
	host    string
	port    int
	from    string
	tlsMode string
	timeout time.Duration
	logger  *slog.Logger
}

// NewSender проверяет конфигурацию и создаёт отправителя.
func NewSender(cfg Config) (*MailSender, error) {
	addr := strings.TrimSpace(cfg.Addr)
	host, portValue, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid SMTP address: %v", ErrInvalidAddress, err)
	}
	host = strings.TrimSpace(host)
	if host == "" {
		return nil, fmt.Errorf("%w: SMTP host is empty", ErrInvalidAddress)
	}
	port, err := strconv.Atoi(portValue)
	if err != nil || port < 1 || port > 65535 {
		return nil, fmt.Errorf("%w: invalid SMTP port %q", ErrInvalidAddress, portValue)
	}

	from := strings.TrimSpace(cfg.From)
	if _, err := netmail.ParseAddress(from); err != nil {
		return nil, fmt.Errorf("%w: invalid sender address: %v", ErrInvalidAddress, err)
	}

	tlsMode := strings.ToLower(strings.TrimSpace(cfg.TLS))
	if tlsMode == "" {
		tlsMode = tlsModeNone
	}
	switch tlsMode {
	case tlsModeNone, tlsModeStartTLS, tlsModeTLS:
	default:
		return nil, fmt.Errorf("email sender: invalid TLS mode %q", cfg.TLS)
	}

	if cfg.Timeout <= 0 {
		return nil, fmt.Errorf("email sender: timeout must be positive")
	}

	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	return &MailSender{
		host:    host,
		port:    port,
		from:    from,
		tlsMode: tlsMode,
		timeout: cfg.Timeout,
		logger:  logger,
	}, nil
}

// Send отправляет одно письмо и возвращает статус провайдера.
func (s *MailSender) Send(ctx context.Context, message EmailMessage) (result Result, err error) {
	started := time.Now()

	ctx, span := otel.Tracer(tracerName).Start(
		ctx,
		"provider.email",
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(s.emailSpanAttributes(message)...),
	)
	defer func() {
		span.SetAttributes(attribute.Int("smtp.status_code", result.ProviderStatus))
		if err != nil {
			text := emailSpanErrorText(err)
			span.RecordError(errors.New(text))
			span.SetStatus(codes.Error, text)
		}
		span.End()
	}()

	prepared, err := s.prepare(message)
	if err != nil {
		result = Result{Duration: time.Since(started)}
		sendErr := &SendError{Class: ClassPermanent, Code: 0, Err: err}
		s.logFailure(ctx, message, result, sendErr)
		return result, sendErr
	}

	client, err := s.newClient()
	if err != nil {
		result = Result{Duration: time.Since(started)}
		sendErr := &SendError{Class: ClassPermanent, Code: 0, Err: err}
		s.logFailure(ctx, message, result, sendErr)
		return result, sendErr
	}

	sendCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	sendErr := client.DialAndSendWithContext(sendCtx, prepared)
	result = Result{Duration: time.Since(started)}
	if sendErr != nil {
		result.ProviderStatus = ErrorCode(sendErr)
		wrapped := &SendError{
			Class: Classify(sendErr),
			Code:  result.ProviderStatus,
			Err:   sendErr,
		}
		s.logFailure(ctx, message, result, wrapped)
		return result, wrapped
	}

	result.ProviderStatus = successStatus
	s.logSuccess(ctx, message, result)
	return result, nil
}

// emailSpanAttributes собирает безопасные атрибуты спана без темы, тела и получателя.
func (s *MailSender) emailSpanAttributes(message EmailMessage) []attribute.KeyValue {
	attrs := []attribute.KeyValue{
		attribute.String("server.address", s.host),
		attribute.Int("server.port", s.port),
	}
	if message.NotificationID != uuid.Nil {
		attrs = append(attrs, attribute.String("notification.id", message.NotificationID.String()))
	}
	if deliveryID, ok := DeliveryIDFromMessageID(message.MessageID); ok {
		attrs = append(attrs, attribute.String("delivery.message_id", deliveryID.String()))
	}

	return attrs
}

// emailSpanErrorText возвращает безопасный текст ошибки только с классом и кодом.
func emailSpanErrorText(err error) string {
	class := "transient"
	if Classify(err) == ClassPermanent {
		class = "permanent"
	}

	return fmt.Sprintf("email send failed: class=%s code=%d", class, ErrorCode(err))
}

// prepare проверяет сообщение и собирает go-mail сообщение.
func (s *MailSender) prepare(message EmailMessage) (*mail.Msg, error) {
	recipient, err := netmail.ParseAddress(strings.TrimSpace(message.To))
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidAddress, err)
	}

	messageID := sanitizeMessageID(message.MessageID)
	if messageID == "" {
		return nil, fmt.Errorf("%w: message ID is empty", ErrInvalidMessage)
	}
	if len(message.TextBody) > MaxMessageBytes {
		return nil, fmt.Errorf(
			"%w: body is %d bytes, limit is %d",
			ErrMessageTooLarge,
			len(message.TextBody),
			MaxMessageBytes,
		)
	}

	msg := mail.NewMsg()
	if err := msg.From(s.from); err != nil {
		return nil, fmt.Errorf("%w: set sender: %v", ErrInvalidAddress, err)
	}
	if err := msg.To(recipient.Address); err != nil {
		return nil, fmt.Errorf("%w: set recipient: %v", ErrInvalidAddress, err)
	}
	msg.Subject(SanitizeSubject(message.Subject))
	msg.SetBodyString(mail.TypeTextPlain, message.TextBody)
	msg.SetMessageIDWithValue(messageID)
	return msg, nil
}

// newClient собирает go-mail клиент под выбранный режим TLS.
func (s *MailSender) newClient() (*mail.Client, error) {
	options := []mail.Option{
		mail.WithTimeout(s.timeout),
		mail.WithPort(s.port),
	}
	switch s.tlsMode {
	case tlsModeStartTLS:
		options = append(options, mail.WithTLSPolicy(mail.TLSMandatory))
	case tlsModeTLS:
		options = append(options, mail.WithSSL())
	default:
		options = append(options, mail.WithTLSPolicy(mail.NoTLS))
	}

	client, err := mail.NewClient(s.host, options...)
	if err != nil {
		return nil, fmt.Errorf("email sender: create SMTP client: %w", err)
	}
	return client, nil
}

// sanitizeMessageID удаляет CR/LF, пробелы и угловые скобки.
func sanitizeMessageID(messageID string) string {
	messageID = strings.NewReplacer("\r", "", "\n", "").Replace(messageID)
	messageID = strings.TrimSpace(messageID)
	messageID = strings.Trim(messageID, "<>")
	return strings.TrimSpace(messageID)
}

// sanitizeLogValue удаляет переводы строк из значения для логов.
func sanitizeLogValue(value string) string {
	value = strings.NewReplacer("\r", "", "\n", "").Replace(value)
	return strings.TrimSpace(value)
}

// logSuccess пишет одно информационное событие без тела, темы и получателя.
func (s *MailSender) logSuccess(ctx context.Context, message EmailMessage, result Result) {
	logger := s.logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	logger.InfoContext(ctx, "email sent", s.logAttrs(message, result)...)
}

// logFailure пишет одно предупреждение с безопасными метаданными.
func (s *MailSender) logFailure(
	ctx context.Context,
	message EmailMessage,
	result Result,
	err error,
) {
	logger := s.logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	attrs := s.logAttrs(message, result)
	attrs = append(attrs, slog.String("error", redactError(err, message)))
	logger.WarnContext(ctx, "email delivery failed", attrs...)
}

// logAttrs собирает общие поля лога.
func (s *MailSender) logAttrs(message EmailMessage, result Result) []any {
	notificationID := ""
	if message.NotificationID != uuid.Nil {
		notificationID = message.NotificationID.String()
	} else if id, ok := DeliveryIDFromMessageID(message.MessageID); ok {
		notificationID = id.String()
	}
	return []any{
		slog.String("notification_id", notificationID),
		slog.String("message_id", sanitizeLogValue(message.MessageID)),
		slog.Int("provider_status", result.ProviderStatus),
		slog.Int64("duration_ms", result.Duration.Milliseconds()),
	}
}

// redactError убирает из текста ошибки тело, тему и адрес получателя.
func redactError(err error, message EmailMessage) string {
	if err == nil {
		return ""
	}
	text := err.Error()
	values := []string{message.TextBody, message.Subject, message.To}
	if address, parseErr := netmail.ParseAddress(strings.TrimSpace(message.To)); parseErr == nil {
		values = append(values, address.Address)
	}
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		text = strings.ReplaceAll(text, value, "[REDACTED]")
	}
	return text
}
