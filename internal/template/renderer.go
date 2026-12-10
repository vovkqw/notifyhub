// Package template рендерит текстовые шаблоны уведомлений.
package template

import (
	"bytes"
	"fmt"
	texttemplate "text/template"

	"github.com/google/uuid"
)

const (
	keyPayload        = "payload"
	keyNotificationID = "notification_id"
	keyEmail          = "email"
)

// Rendered - готовые тема и текст письма.
type Rendered struct {
	Subject string
	Body    string
}

// Render исполняет шаблоны subject и body с общими данными data.
// Ошибки разбора, исполнения и обращения к отсутствующему ключу
// возвращаются с контекстом, частичный результат не отдаётся.
func Render(subject, body string, data map[string]any) (Rendered, error) {
	subjectTemplate, err := texttemplate.New("subject").
		Option("missingkey=error").
		Parse(subject)
	if err != nil {
		return Rendered{}, fmt.Errorf("template: parse subject: %w", err)
	}

	bodyTemplate, err := texttemplate.New("body").
		Option("missingkey=error").
		Parse(body)
	if err != nil {
		return Rendered{}, fmt.Errorf("template: parse body: %w", err)
	}

	var subjectBuffer bytes.Buffer
	if err := subjectTemplate.Execute(&subjectBuffer, data); err != nil {
		return Rendered{}, fmt.Errorf("template: execute subject: %w", err)
	}

	var bodyBuffer bytes.Buffer
	if err := bodyTemplate.Execute(&bodyBuffer, data); err != nil {
		return Rendered{}, fmt.Errorf("template: execute body: %w", err)
	}

	return Rendered{Subject: subjectBuffer.String(), Body: bodyBuffer.String()}, nil
}

// BuildData собирает данные для Render: ключи payload доступны на верхнем
// уровне, а служебные значения лежат в payload, notification_id и email.
// Служебные ключи перекрывают одноимённые ключи payload. Nil payload
// превращается в пустую карту.
func BuildData(payload map[string]any, notificationID uuid.UUID, email string) map[string]any {
	payloadCopy := make(map[string]any, len(payload))
	for key, value := range payload {
		payloadCopy[key] = value
	}

	data := make(map[string]any, len(payloadCopy)+3)
	for key, value := range payloadCopy {
		data[key] = value
	}
	data[keyPayload] = payloadCopy
	data[keyNotificationID] = notificationID.String()
	data[keyEmail] = email

	return data
}
