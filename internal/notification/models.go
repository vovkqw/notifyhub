// Package notification defines delivery domain models and their states.
package notification

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// Channel is a delivery transport.
type Channel string

// Supported channels.
const (
	ChannelEmail   Channel = "email"
	ChannelWebhook Channel = "webhook"
)

// Valid reports whether the channel is supported.
func (c Channel) Valid() bool {
	switch c {
	case ChannelEmail, ChannelWebhook:
		return true
	default:
		return false
	}
}

// Status is the lifecycle state of a notification.
type Status string

// Notification lifecycle states.
const (
	StatusPending   Status = "pending"
	StatusScheduled Status = "scheduled"
	StatusRetrying  Status = "retrying"
	StatusDelivered Status = "delivered"
	StatusFailed    Status = "failed"
	StatusDead      Status = "dead"
	StatusCanceled  Status = "canceled"
)

// Valid reports whether the status is known.
func (s Status) Valid() bool {
	switch s {
	case StatusPending, StatusScheduled, StatusRetrying, StatusDelivered, StatusFailed, StatusDead, StatusCanceled:
		return true
	default:
		return false
	}
}

// Terminal reports whether the status can no longer transition.
func (s Status) Terminal() bool {
	switch s {
	case StatusDelivered, StatusFailed, StatusDead, StatusCanceled:
		return true
	default:
		return false
	}
}

// Outcome is the result of a single delivery attempt.
type Outcome string

// Delivery attempt outcomes.
const (
	OutcomeSuccess        Outcome = "success"
	OutcomeTransientError Outcome = "transient_error"
	OutcomePermanentError Outcome = "permanent_error"
	OutcomeCanceled       Outcome = "canceled"
)

// Valid reports whether the outcome is known.
func (o Outcome) Valid() bool {
	switch o {
	case OutcomeSuccess, OutcomeTransientError, OutcomePermanentError, OutcomeCanceled:
		return true
	default:
		return false
	}
}

// Notification is a queued email or webhook delivery.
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

// Attempt is one delivery try for a notification.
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

// WebhookEndpoint is a webhook destination and its encrypted signing secret.
type WebhookEndpoint struct {
	ID               uuid.UUID
	URL              string
	SecretNonce      []byte
	SecretCiphertext []byte
	Enabled          bool
	CreatedAt        time.Time
	UpdatedAt        time.Time
}

// Template is a named email body.
type Template struct {
	Slug      string
	Channel   string
	Subject   string
	Body      string
	CreatedAt time.Time
	UpdatedAt time.Time
}

// OutboxEvent is a pending broker publication.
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
	Attempts      int
	LastError     *string
	CreatedAt     time.Time
}

// IdempotencyKey records a create request hash for replay detection.
type IdempotencyKey struct {
	Key            string
	RequestHash    []byte
	NotificationID uuid.UUID
	CreatedAt      time.Time
	ExpiresAt      time.Time
}
