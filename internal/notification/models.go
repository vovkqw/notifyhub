// Package notification описывает доменные модели доставки и их состояния.
package notification

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// Channel - транспорт доставки.
type Channel string

// Поддерживаемые каналы.
const (
	ChannelEmail   Channel = "email"
	ChannelWebhook Channel = "webhook"
)

// Valid сообщает, поддерживается ли канал.
func (c Channel) Valid() bool {
	switch c {
	case ChannelEmail, ChannelWebhook:
		return true
	default:
		return false
	}
}

// Status - состояние уведомления в жизненном цикле.
type Status string

// Статусы жизненного цикла уведомления.
const (
	StatusPending   Status = "pending"
	StatusScheduled Status = "scheduled"
	StatusRetrying  Status = "retrying"
	StatusDelivered Status = "delivered"
	StatusFailed    Status = "failed"
	StatusDead      Status = "dead"
	StatusCanceled  Status = "canceled"
)

// Valid сообщает, известен ли статус.
func (s Status) Valid() bool {
	switch s {
	case StatusPending, StatusScheduled, StatusRetrying, StatusDelivered, StatusFailed, StatusDead, StatusCanceled:
		return true
	default:
		return false
	}
}

// Terminal сообщает, что статус больше не может измениться.
func (s Status) Terminal() bool {
	switch s {
	case StatusDelivered, StatusFailed, StatusDead, StatusCanceled:
		return true
	default:
		return false
	}
}

// CanTransitionTo проверяет допустимый переход между статусами.
// Переходы из failed и dead в pending разрешены только replay.
func (s Status) CanTransitionTo(next Status) bool {
	switch s {
	case StatusScheduled:
		return next == StatusPending ||
			next == StatusRetrying ||
			next == StatusDelivered ||
			next == StatusFailed ||
			next == StatusDead ||
			next == StatusCanceled
	case StatusPending, StatusRetrying:
		return next == StatusRetrying ||
			next == StatusDelivered ||
			next == StatusFailed ||
			next == StatusDead ||
			next == StatusCanceled
	case StatusFailed, StatusDead:
		return next == StatusPending
	default:
		return false
	}
}

// Outcome - результат одной попытки доставки.
type Outcome string

// Исходы попыток доставки.
const (
	OutcomeSuccess        Outcome = "success"
	OutcomeTransientError Outcome = "transient_error"
	OutcomePermanentError Outcome = "permanent_error"
	OutcomeCanceled       Outcome = "canceled"
)

// Valid сообщает, известен ли исход.
func (o Outcome) Valid() bool {
	switch o {
	case OutcomeSuccess, OutcomeTransientError, OutcomePermanentError, OutcomeCanceled:
		return true
	default:
		return false
	}
}

// Notification - поставленная в очередь доставка email или webhook.
type Notification struct {
	ID                uuid.UUID
	Channel           Channel
	Email             *string
	WebhookEndpointID *uuid.UUID
	TemplateSlug      *string
	Payload           json.RawMessage
	Status            Status
	ScheduledAt       time.Time
	Attempts          int
	LastError         *string
	DeliveredAt       *time.Time
	CanceledAt        *time.Time
	CreatedAt         time.Time
	UpdatedAt         time.Time
}

// Attempt - одна попытка доставки уведомления.
type Attempt struct {
	ID             int64
	NotificationID uuid.UUID
	AttemptNo      int
	Outcome        Outcome
	ProviderStatus *int32
	Error          *string
	DurationMS     *int32
	StartedAt      time.Time
	FinishedAt     *time.Time
}

// WebhookEndpoint - webhook-адрес и его зашифрованный секрет подписи.
type WebhookEndpoint struct {
	ID               uuid.UUID
	URL              string
	SecretNonce      []byte
	SecretCiphertext []byte
	Enabled          bool
	CreatedAt        time.Time
	UpdatedAt        time.Time
}

// Template - именованный шаблон письма.
type Template struct {
	Slug      string
	Channel   string
	Subject   string
	Body      string
	CreatedAt time.Time
	UpdatedAt time.Time
}

// OutboxEvent - ожидающая публикации запись outbox.
type OutboxEvent struct {
	ID            int64
	MessageID     uuid.UUID
	AggregateType string
	AggregateID   uuid.UUID
	EventType     string
	Payload       json.RawMessage
	TraceParent   *string
	AvailableAt   time.Time
	PublishedAt   *time.Time
	ClaimedAt     *time.Time
	ClaimedBy     *string
	Attempts      int
	LastError     *string
	CreatedAt     time.Time
}

// IdempotencyKey хранит хеш create-запроса для обнаружения повторов.
type IdempotencyKey struct {
	Key            string
	RequestHash    []byte
	NotificationID uuid.UUID
	CreatedAt      time.Time
	ExpiresAt      time.Time
}
