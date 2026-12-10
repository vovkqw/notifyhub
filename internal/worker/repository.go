// Package worker доставляет уведомления из RabbitMQ и сохраняет результат попытки.
package worker

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/vovkqw/notifyhub/internal/notification"
)

// Repository хранит доступ к уведомлениям, попыткам и advisory lock.
type Repository interface {
	WithNotificationLock(ctx context.Context, notificationID uuid.UUID, fn func(context.Context) error) (bool, error)
	GetNotification(ctx context.Context, id uuid.UUID) (notification.Notification, error)
	GetTemplate(ctx context.Context, slug string) (notification.Template, error)
	GetWebhookEndpoint(ctx context.Context, id uuid.UUID) (notification.WebhookEndpoint, error)
	SaveResult(ctx context.Context, result AttemptResult) error
}

// AttemptResult - результат одной попытки доставки и новый статус уведомления.
type AttemptResult struct {
	NotificationID uuid.UUID
	AttemptNo      int
	Outcome        notification.Outcome
	ProviderStatus *int32
	Error          *string
	Duration       time.Duration
	StartedAt      time.Time
	FinishedAt     time.Time
	Status         notification.Status
	LastError      *string
}
