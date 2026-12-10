package email

import (
	"context"
	"strings"
	"time"

	"github.com/google/uuid"
)

const (
	// MessageIDDomain - домен, используемый в стабильном Message-ID.
	MessageIDDomain = "notifyhub.local"
	// MaxSubjectRunes - максимальная длина темы в символах Unicode.
	MaxSubjectRunes = 200
	// MaxMessageBytes - максимальный размер текстового тела письма.
	MaxMessageBytes = 1 << 20

	messageIDSeparator = "@"
)

// EmailMessage - данные одного письма для отправки.
//
//nolint:revive // EmailMessage - имя публичного API.
type EmailMessage struct {
	To        string
	Subject   string
	TextBody  string
	MessageID string
}

// Result - итог отправки через провайдера.
type Result struct {
	ProviderStatus int
	Duration       time.Duration
}

// Sender - контракт отправки email-сообщений.
type Sender interface {
	Send(ctx context.Context, message EmailMessage) (Result, error)
}

// NewMessageID строит стабильный Message-ID для notification ID.
func NewMessageID(notificationID uuid.UUID) string {
	return "<" + notificationID.String() + messageIDSeparator + MessageIDDomain + ">"
}

// SanitizeSubject удаляет CR/LF, обрезает пробелы и ограничивает тему
// значением MaxSubjectRunes.
func SanitizeSubject(subject string) string {
	subject = strings.NewReplacer("\r", "", "\n", "").Replace(subject)
	subject = strings.TrimSpace(subject)
	runes := []rune(subject)
	if len(runes) <= MaxSubjectRunes {
		return subject
	}
	return string(runes[:MaxSubjectRunes])
}

// NotificationIDFromMessageID извлекает notification ID из Message-ID.
func NotificationIDFromMessageID(messageID string) (uuid.UUID, bool) {
	value := strings.TrimSpace(messageID)
	value = strings.Trim(value, "<>")
	value = strings.TrimSpace(value)

	at := strings.LastIndex(value, messageIDSeparator)
	if at <= 0 || at == len(value)-1 {
		return uuid.Nil, false
	}
	if !strings.EqualFold(value[at+1:], MessageIDDomain) {
		return uuid.Nil, false
	}

	id, err := uuid.Parse(value[:at])
	if err != nil {
		return uuid.Nil, false
	}
	return id, true
}
