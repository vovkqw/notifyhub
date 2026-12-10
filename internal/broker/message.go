package broker

import (
	"github.com/google/uuid"
	"github.com/rabbitmq/amqp091-go"

	"github.com/vovkqw/notifyhub/internal/notification"
)

// Message - сообщение о доставке уведомления.
type Message struct {
	Version        int                  `json:"v"`
	MessageID      uuid.UUID            `json:"message_id"`
	NotificationID uuid.UUID            `json:"notification_id"`
	Channel        notification.Channel `json:"channel"`
	Attempt        int                  `json:"attempt"`
}

// Headers собирает AMQP-заголовки сообщения.
func (m Message) Headers(traceparent, lastError string) amqp091.Table {
	headers := amqp091.Table{
		HeaderMessageID:      m.MessageID.String(),
		HeaderNotificationID: m.NotificationID.String(),
		HeaderChannel:        string(m.Channel),
		HeaderAttempt:        int32(m.Attempt), //nolint:gosec // номер попытки ограничен MaxAttempts
	}
	if traceparent != "" {
		headers[HeaderTraceparent] = traceparent
	}
	if lastError != "" {
		headers[HeaderLastError] = lastError
	}
	return headers
}
