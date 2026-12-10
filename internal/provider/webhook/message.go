// Package webhook реализует отправку HTTP webhook-сообщений.
package webhook

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"

	webhookguard "github.com/vovkqw/notifyhub/internal/webhook"
)

const (
	// HeaderDelivery - заголовок со стабильным ID доставки.
	HeaderDelivery = "X-NotifyHub-Delivery"
	// HeaderTimestamp - заголовок с Unix-временем подписи в секундах.
	HeaderTimestamp = "X-NotifyHub-Timestamp"
	// HeaderSignature - заголовок с HMAC-подписью тела.
	HeaderSignature = "X-NotifyHub-Signature"
	// HeaderAttempt - заголовок с номером попытки доставки.
	HeaderAttempt = "X-NotifyHub-Attempt"

	// MaxResponseBytes - максимум байт тела ответа, которые читает отправитель.
	MaxResponseBytes = 64 << 10
	// maxErrorMessage - максимум байт тела ошибки в ProviderError.Message.
	maxErrorMessage = 1024
	// DefaultTimeout - таймаут HTTP-клиента по умолчанию.
	DefaultTimeout = 10 * time.Second
	// MaxRedirects - максимум разрешённых перенаправлений.
	MaxRedirects = 3
)

// WebhookMessage - данные одного webhook-вызова.
//
//nolint:revive // WebhookMessage - имя публичного API.
type WebhookMessage struct {
	EndpointID     uuid.UUID
	URL            string
	Secret         []byte
	Body           []byte
	MessageID      uuid.UUID
	Attempt        int
	NotificationID uuid.UUID
}

// Result - итог отправки через провайдера.
type Result struct {
	ProviderStatus int
	Duration       time.Duration
}

// Sender - контракт отправки webhook-сообщений.
type Sender interface {
	Send(ctx context.Context, message WebhookMessage) (Result, error)
}

// Config - настройки HTTP-отправителя.
type Config struct {
	Timeout      time.Duration         // 0 - 10s по умолчанию, отрицательное значение недопустимо
	Logger       *slog.Logger          // nil - логи отключены
	Transport    http.RoundTripper     // nil - транспорт с SSRF-защитой
	AllowPrivate bool                  // true - разрешает частные и локальные адреса
	Resolver     webhookguard.Resolver // nil - системный резолвер
}

// HTTPSender отправляет webhook-сообщения по HTTP.
type HTTPSender struct {
	client *http.Client
	logger *slog.Logger
	guard  *webhookguard.Guard
	now    func() time.Time
}
