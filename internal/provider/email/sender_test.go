package email

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/wneessen/go-mail"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func newTestSender(t *testing.T, addr string, logger *slog.Logger) *MailSender {
	t.Helper()

	sender, err := NewSender(Config{
		Addr:    addr,
		From:    "NotifyHub <no-reply@example.com>",
		TLS:     "none",
		Timeout: 5 * time.Second,
		Logger:  logger,
	})
	if err != nil {
		t.Fatalf("NewSender() error = %v", err)
	}
	return sender
}

func TestNewSenderValidation(t *testing.T) {
	valid := Config{
		Addr:    "127.0.0.1:25",
		From:    "NotifyHub <no-reply@example.com>",
		TLS:     "",
		Timeout: time.Second,
	}

	tests := []struct {
		name    string
		cfg     Config
		wantErr bool
		wantIs  error
	}{
		{name: "valid empty tls", cfg: valid},
		{name: "valid uppercase starttls", cfg: Config{
			Addr: "127.0.0.1:587", From: "no-reply@example.com",
			TLS: "STARTTLS", Timeout: time.Second,
		}},
		{name: "missing port", cfg: Config{
			Addr: "localhost", From: "no-reply@example.com",
			TLS: "none", Timeout: time.Second,
		}, wantErr: true, wantIs: ErrInvalidAddress},
		{name: "empty host", cfg: Config{
			Addr: ":25", From: "no-reply@example.com",
			TLS: "none", Timeout: time.Second,
		}, wantErr: true, wantIs: ErrInvalidAddress},
		{name: "invalid port", cfg: Config{
			Addr: "127.0.0.1:0", From: "no-reply@example.com",
			TLS: "none", Timeout: time.Second,
		}, wantErr: true, wantIs: ErrInvalidAddress},
		{name: "non numeric port", cfg: Config{
			Addr: "127.0.0.1:smtp", From: "no-reply@example.com",
			TLS: "none", Timeout: time.Second,
		}, wantErr: true, wantIs: ErrInvalidAddress},
		{name: "invalid from", cfg: Config{
			Addr: "127.0.0.1:25", From: "not an address",
			TLS: "none", Timeout: time.Second,
		}, wantErr: true, wantIs: ErrInvalidAddress},
		{name: "invalid tls", cfg: Config{
			Addr: "127.0.0.1:25", From: "no-reply@example.com",
			TLS: "ssl", Timeout: time.Second,
		}, wantErr: true},
		{name: "zero timeout", cfg: Config{
			Addr: "127.0.0.1:25", From: "no-reply@example.com",
			TLS: "none", Timeout: 0,
		}, wantErr: true},
		{name: "negative timeout", cfg: Config{
			Addr: "127.0.0.1:25", From: "no-reply@example.com",
			TLS: "none", Timeout: -time.Second,
		}, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sender, err := NewSender(tt.cfg)
			if tt.wantErr {
				if err == nil {
					t.Fatal("NewSender() error = nil, want error")
				}
				if tt.wantIs != nil && !errors.Is(err, tt.wantIs) {
					t.Fatalf("NewSender() error = %v, want Is(%v)", err, tt.wantIs)
				}
				return
			}
			if err != nil {
				t.Fatalf("NewSender() error = %v", err)
			}
			if sender == nil {
				t.Fatal("NewSender() returned nil sender")
			}
		})
	}
}

func TestSendInputErrors(t *testing.T) {
	sender := newTestSender(t, "127.0.0.1:1", nil)
	validID := NewMessageID(uuid.MustParse("11111111-1111-1111-1111-111111111111"))

	tests := []struct {
		name    string
		message EmailMessage
		wantIs  error
	}{
		{
			name: "invalid recipient",
			message: EmailMessage{
				To: "not an address", Subject: "subject",
				TextBody: "body", MessageID: validID,
			},
			wantIs: ErrInvalidAddress,
		},
		{
			name: "empty message id",
			message: EmailMessage{
				To: "user@example.com", Subject: "subject",
				TextBody: "body", MessageID: "",
			},
			wantIs: ErrInvalidMessage,
		},
		{
			name: "message id with crlf only",
			message: EmailMessage{
				To: "user@example.com", Subject: "subject",
				TextBody: "body", MessageID: "\r\n",
			},
			wantIs: ErrInvalidMessage,
		},
		{
			name: "message body too large",
			message: EmailMessage{
				To: "user@example.com", Subject: "subject",
				TextBody: strings.Repeat("x", MaxMessageBytes+1), MessageID: validID,
			},
			wantIs: ErrMessageTooLarge,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := sender.Send(context.Background(), tt.message)
			if err == nil {
				t.Fatal("Send() error = nil, want error")
			}
			if !errors.Is(err, tt.wantIs) {
				t.Fatalf("Send() error = %v, want Is(%v)", err, tt.wantIs)
			}
			if result.ProviderStatus != 0 {
				t.Fatalf("ProviderStatus = %d, want 0", result.ProviderStatus)
			}
			if result.Duration < 0 {
				t.Fatalf("Duration = %v, want non-negative", result.Duration)
			}

			var sendErr *SendError
			if !errors.As(err, &sendErr) {
				t.Fatalf("Send() error type = %T, want *SendError", err)
			}
			if sendErr.Class != ClassPermanent {
				t.Fatalf("Class = %v, want permanent", sendErr.Class)
			}
			if sendErr.Code != 0 {
				t.Fatalf("Code = %d, want 0", sendErr.Code)
			}
		})
	}
}

func TestSendSuccess(t *testing.T) {
	server := startFakeSMTP(t, 0, 0)
	sender := newTestSender(t, server.addr(), nil)

	id := uuid.MustParse("11111111-1111-1111-1111-111111111111")
	messageID := NewMessageID(id)
	body := "Unique plain text body\nsecond line"
	message := EmailMessage{
		To:        "User <user@example.com>",
		Subject:   "  Hello\r\nBcc: attacker@example.com  ",
		TextBody:  body,
		MessageID: messageID,
	}

	result, err := sender.Send(context.Background(), message)
	if err != nil {
		t.Fatalf("Send() error = %v", err)
	}
	if result.ProviderStatus != 250 {
		t.Fatalf("ProviderStatus = %d, want 250", result.ProviderStatus)
	}
	if result.Duration <= 0 {
		t.Fatalf("Duration = %v, want positive", result.Duration)
	}

	server.wait(t)
	data := server.capturedData()
	if !strings.Contains(data, "Message-ID: "+messageID) {
		t.Fatalf("captured DATA does not contain exact Message-ID %q:\n%s", messageID, data)
	}
	if !strings.Contains(data, "Subject: HelloBcc: attacker@example.com") {
		t.Fatalf("captured DATA does not contain sanitized subject:\n%s", data)
	}
	if strings.Contains(data, "\r\nBcc:") {
		t.Fatalf("captured DATA contains injected Bcc header:\n%s", data)
	}
	if !strings.Contains(strings.ReplaceAll(data, "\r\n", "\n"), body) {
		t.Fatalf("captured DATA does not contain body:\n%s", data)
	}

	recipients := server.capturedRecipients()
	if len(recipients) != 1 || !strings.Contains(recipients[0], "user@example.com") {
		t.Fatalf("captured recipients = %v, want one user@example.com", recipients)
	}
	if from := server.capturedFrom(); !strings.Contains(from, "no-reply@example.com") {
		t.Fatalf("captured sender = %q, want no-reply@example.com", from)
	}
}

func TestSendSMTPErrors(t *testing.T) {
	tests := []struct {
		name     string
		rcptCode int
		dataCode int
		wantCode int
		want     Class
	}{
		{name: "rcpt 451 transient", rcptCode: 451, wantCode: 451, want: ClassTransient},
		{name: "rcpt 550 permanent", rcptCode: 550, wantCode: 550, want: ClassPermanent},
		{name: "data 451 transient", dataCode: 451, wantCode: 451, want: ClassTransient},
		{name: "data 550 permanent", dataCode: 550, wantCode: 550, want: ClassPermanent},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := startFakeSMTP(t, tt.rcptCode, tt.dataCode)
			sender := newTestSender(t, server.addr(), nil)

			message := EmailMessage{
				To:        "user@example.com",
				Subject:   "subject",
				TextBody:  "body",
				MessageID: NewMessageID(uuid.MustParse("22222222-2222-2222-2222-222222222222")),
			}
			result, err := sender.Send(context.Background(), message)
			if err == nil {
				t.Fatal("Send() error = nil, want error")
			}
			if result.ProviderStatus != tt.wantCode {
				t.Fatalf("ProviderStatus = %d, want %d", result.ProviderStatus, tt.wantCode)
			}
			if result.Duration < 0 {
				t.Fatalf("Duration = %v, want non-negative", result.Duration)
			}

			var sendErr *SendError
			if !errors.As(err, &sendErr) {
				t.Fatalf("Send() error type = %T, want *SendError", err)
			}
			if sendErr.Code != tt.wantCode {
				t.Fatalf("SendError.Code = %d, want %d", sendErr.Code, tt.wantCode)
			}
			if sendErr.Class != tt.want {
				t.Fatalf("SendError.Class = %v, want %v", sendErr.Class, tt.want)
			}
			if got := IsTransient(err); got != (tt.want == ClassTransient) {
				t.Fatalf("IsTransient() = %v", got)
			}
			if got := IsPermanent(err); got != (tt.want == ClassPermanent) {
				t.Fatalf("IsPermanent() = %v", got)
			}

			var mailErr *mail.SendError
			if !errors.As(err, &mailErr) {
				t.Fatalf("wrapped error does not contain *mail.SendError: %v", err)
			}
			if got := mailErr.ErrorCode(); got != tt.wantCode {
				t.Fatalf("go-mail ErrorCode() = %d, want %d", got, tt.wantCode)
			}
			if got := mailErr.IsTemp(); got != (tt.want == ClassTransient) {
				t.Fatalf("go-mail IsTemp() = %v, class %v", got, tt.want)
			}

			server.wait(t)
		})
	}
}

func TestSendUnicodeSubject(t *testing.T) {
	server := startFakeSMTP(t, 0, 0)
	sender := newTestSender(t, server.addr(), nil)

	subject := "Привет, мир - уведомление"
	message := EmailMessage{
		To:        "user@example.com",
		Subject:   subject,
		TextBody:  "Тело письма",
		MessageID: NewMessageID(uuid.MustParse("33333333-3333-3333-3333-333333333333")),
	}
	result, err := sender.Send(context.Background(), message)
	if err != nil {
		t.Fatalf("Send() error = %v", err)
	}
	if result.ProviderStatus != 250 {
		t.Fatalf("ProviderStatus = %d, want 250", result.ProviderStatus)
	}

	server.wait(t)
	data := server.capturedData()
	if !strings.Contains(strings.ToLower(data), "subject:") {
		t.Fatalf("captured DATA does not contain Subject header:\n%s", data)
	}
	if !strings.Contains(strings.ToLower(data), "utf-8") {
		t.Fatalf("captured DATA does not contain encoded UTF-8 subject:\n%s", data)
	}
}

func TestSendLogsSeparateNotificationAndDeliveryIDs(t *testing.T) {
	server := startFakeSMTP(t, 0, 0)
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	sender := newTestSender(t, server.addr(), logger)

	notificationID := uuid.MustParse("11111111-1111-1111-1111-111111111111")
	deliveryID := uuid.MustParse("22222222-2222-2222-2222-222222222222")
	message := EmailMessage{
		To:             "user@example.com",
		Subject:        "subject",
		TextBody:       "body",
		NotificationID: notificationID,
		MessageID:      NewMessageID(deliveryID),
	}
	if _, err := sender.Send(context.Background(), message); err != nil {
		t.Fatalf("Send() error = %v", err)
	}
	server.wait(t)

	var record map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(logs.String())), &record); err != nil {
		t.Fatalf("decode log record: %v\n%s", err, logs.String())
	}
	if got := record["notification_id"]; got != notificationID.String() {
		t.Errorf("log notification_id = %v, want %s", got, notificationID)
	}
	if got := record["message_id"]; got != NewMessageID(deliveryID) {
		t.Errorf("log message_id = %v, want %s", got, NewMessageID(deliveryID))
	}
}

func TestSendLogging(t *testing.T) {
	id := uuid.MustParse("44444444-4444-4444-4444-444444444444")
	subject := "Log secret subject 12345"
	body := "Log secret body 67890"
	recipient := "user@example.com"

	tests := []struct {
		name     string
		rcptCode int
		wantCode int
		wantWarn bool
	}{
		{name: "success", wantCode: 250},
		{name: "failure", rcptCode: 550, wantCode: 550, wantWarn: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := startFakeSMTP(t, tt.rcptCode, 0)
			var logs bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&logs, nil))
			sender := newTestSender(t, server.addr(), logger)

			message := EmailMessage{
				To:        recipient,
				Subject:   subject,
				TextBody:  body,
				MessageID: NewMessageID(id),
			}
			result, err := sender.Send(context.Background(), message)
			if tt.wantWarn {
				if err == nil {
					t.Fatal("Send() error = nil, want error")
				}
			} else if err != nil {
				t.Fatalf("Send() error = %v", err)
			}
			if result.ProviderStatus != tt.wantCode {
				t.Fatalf("ProviderStatus = %d, want %d", result.ProviderStatus, tt.wantCode)
			}
			server.wait(t)

			logText := logs.String()
			if !strings.Contains(logText, "message_id") {
				t.Fatalf("logs do not contain message_id:\n%s", logText)
			}
			if !strings.Contains(logText, "provider_status") {
				t.Fatalf("logs do not contain provider_status:\n%s", logText)
			}
			if !strings.Contains(logText, "notification_id") {
				t.Fatalf("logs do not contain notification_id:\n%s", logText)
			}
			if strings.Contains(logText, subject) {
				t.Fatalf("logs contain subject:\n%s", logText)
			}
			if strings.Contains(logText, body) {
				t.Fatalf("logs contain body:\n%s", logText)
			}
			if strings.Contains(logText, recipient) {
				t.Fatalf("logs contain full recipient:\n%s", logText)
			}
			if tt.wantWarn && !strings.Contains(logText, `"error"`) {
				t.Fatalf("logs do not contain error field:\n%s", logText)
			}
			if !tt.wantWarn && strings.Contains(logText, `"error"`) {
				t.Fatalf("success log contains error field:\n%s", logText)
			}

			var record map[string]any
			if err := json.Unmarshal([]byte(strings.TrimSpace(logText)), &record); err != nil {
				t.Fatalf("decode log record: %v\n%s", err, logText)
			}
			if got := record["message_id"]; got != NewMessageID(id) {
				t.Fatalf("log message_id = %v, want %s", got, NewMessageID(id))
			}
			if got := record["notification_id"]; got != id.String() {
				t.Fatalf("log notification_id = %v, want %s", got, id)
			}
			if got := record["provider_status"]; got != float64(tt.wantCode) {
				t.Fatalf("log provider_status = %v, want %d", got, tt.wantCode)
			}
		})
	}
}

func installEmailSpanRecorder(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()

	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)

	t.Cleanup(func() {
		otel.SetTracerProvider(previous)
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Errorf("shutdown tracer provider: %v", err)
		}
	})

	return recorder
}

func onlyEmailSpan(t *testing.T, recorder *tracetest.SpanRecorder) sdktrace.ReadOnlySpan {
	t.Helper()

	spans := recorder.Ended()
	if len(spans) != 1 {
		t.Fatalf("ended spans = %d, want 1", len(spans))
	}
	return spans[0]
}

func emailSpanAttributesByKey(span sdktrace.ReadOnlySpan) map[attribute.Key]attribute.Value {
	attrs := make(map[attribute.Key]attribute.Value, len(span.Attributes()))
	for _, attr := range span.Attributes() {
		attrs[attr.Key] = attr.Value
	}
	return attrs
}

func assertEmailSpanTextSafe(t *testing.T, span sdktrace.ReadOnlySpan, values ...string) {
	t.Helper()

	var texts []string
	for _, attr := range span.Attributes() {
		texts = append(texts, string(attr.Key), attr.Value.String())
	}
	for _, event := range span.Events() {
		texts = append(texts, event.Name)
		for _, attr := range event.Attributes {
			texts = append(texts, string(attr.Key), attr.Value.String())
		}
	}

	text := strings.Join(texts, "\n")
	for _, value := range values {
		if value == "" {
			continue
		}
		if strings.Contains(text, value) {
			t.Errorf("span contains sensitive value %q: %s", value, text)
		}
	}
}

func TestSendSpanSuccess(t *testing.T) {
	server := startFakeSMTP(t, 0, 0)
	sender := newTestSender(t, server.addr(), nil)
	recorder := installEmailSpanRecorder(t)

	notificationID := uuid.MustParse("11111111-1111-4111-8111-111111111111")
	deliveryID := uuid.MustParse("22222222-2222-4222-8222-222222222222")
	message := EmailMessage{
		To:             "user@example.com",
		Subject:        "span subject",
		TextBody:       "span body",
		NotificationID: notificationID,
		MessageID:      NewMessageID(deliveryID),
	}

	result, err := sender.Send(context.Background(), message)
	if err != nil {
		t.Fatalf("Send() error = %v", err)
	}
	if result.ProviderStatus != successStatus {
		t.Fatalf("ProviderStatus = %d, want %d", result.ProviderStatus, successStatus)
	}
	server.wait(t)

	span := onlyEmailSpan(t, recorder)
	if span.Name() != "provider.email" {
		t.Errorf("span name = %q, want provider.email", span.Name())
	}
	if span.SpanKind() != trace.SpanKindClient {
		t.Errorf("span kind = %v, want client", span.SpanKind())
	}
	if span.Status().Code == codes.Error {
		t.Errorf("span status = %v, want non-error", span.Status())
	}

	attrs := emailSpanAttributesByKey(span)
	if got := attrs["server.address"].AsString(); got != sender.host {
		t.Errorf("server.address = %q, want %q", got, sender.host)
	}
	if got := attrs["server.port"].AsInt64(); got != int64(sender.port) {
		t.Errorf("server.port = %d, want %d", got, sender.port)
	}
	if got := attrs["smtp.status_code"].AsInt64(); got != successStatus {
		t.Errorf("smtp.status_code = %d, want %d", got, successStatus)
	}
	if got := attrs["notification.id"].AsString(); got != notificationID.String() {
		t.Errorf("notification.id = %q, want %q", got, notificationID)
	}
	if got := attrs["delivery.message_id"].AsString(); got != deliveryID.String() {
		t.Errorf("delivery.message_id = %q, want %q", got, deliveryID)
	}
	assertEmailSpanTextSafe(t, span, message.To, message.Subject, message.TextBody)
}

func TestSendSpanError(t *testing.T) {
	const (
		recipient     = "span-secret@example.com"
		subjectMarker = "span-subject-marker"
		bodyMarker    = "span-body-marker"
	)

	server := startFakeSMTP(t, 550, 0)
	sender := newTestSender(t, server.addr(), nil)
	recorder := installEmailSpanRecorder(t)

	message := EmailMessage{
		To:        recipient,
		Subject:   subjectMarker,
		TextBody:  bodyMarker,
		MessageID: NewMessageID(uuid.MustParse("33333333-3333-4333-8333-333333333333")),
	}

	result, err := sender.Send(context.Background(), message)
	if err == nil {
		t.Fatal("Send() error = nil, want error")
	}
	if result.ProviderStatus != 550 {
		t.Fatalf("ProviderStatus = %d, want 550", result.ProviderStatus)
	}
	server.wait(t)

	span := onlyEmailSpan(t, recorder)
	if span.Name() != "provider.email" {
		t.Errorf("span name = %q, want provider.email", span.Name())
	}
	if span.SpanKind() != trace.SpanKindClient {
		t.Errorf("span kind = %v, want client", span.SpanKind())
	}
	if span.Status().Code != codes.Error {
		t.Errorf("span status = %v, want error", span.Status())
	}
	if !strings.Contains(span.Status().Description, "permanent") {
		t.Errorf("span status description = %q, want class", span.Status().Description)
	}
	if !strings.Contains(span.Status().Description, "550") {
		t.Errorf("span status description = %q, want code", span.Status().Description)
	}
	if len(span.Events()) == 0 {
		t.Error("span has no recorded error event")
	}

	attrs := emailSpanAttributesByKey(span)
	if got := attrs["smtp.status_code"].AsInt64(); got != 550 {
		t.Errorf("smtp.status_code = %d, want 550", got)
	}
	assertEmailSpanTextSafe(t, span, recipient, subjectMarker, bodyMarker)
}
