package webhook

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"

	webhookguard "github.com/vovkqw/notifyhub/internal/webhook"
)

// Class - класс ошибки отправки.
type Class uint8

const (
	// Transient - ошибку можно повторить.
	Transient Class = iota
	// Permanent - повтор не поможет.
	Permanent
)

var (
	// ErrInvalidMessage - некорректное webhook-сообщение.
	ErrInvalidMessage = errors.New("invalid webhook message")
	// ErrRedirect - недопустимое перенаправление.
	ErrRedirect = errors.New("invalid webhook redirect")
)

// ProviderError - ошибка отправки с классом и HTTP-статусом.
type ProviderError struct {
	Class      Class
	StatusCode int
	Message    string
	Cause      error
}

// Error возвращает текстовое описание ошибки.
func (e *ProviderError) Error() string {
	if e == nil {
		return ""
	}
	class := "transient"
	if e.Class == Permanent {
		class = "permanent"
	}
	if e.Message != "" {
		return fmt.Sprintf("webhook send failed: class=%s status=%d: %s", class, e.StatusCode, e.Message)
	}
	if e.Cause != nil {
		return fmt.Sprintf("webhook send failed: class=%s status=%d: %v", class, e.StatusCode, e.Cause)
	}
	return fmt.Sprintf("webhook send failed: class=%s status=%d", class, e.StatusCode)
}

// Unwrap возвращает исходную ошибку.
func (e *ProviderError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// ClassifyStatus определяет класс ошибки по HTTP-статусу.
func ClassifyStatus(status int) Class {
	switch {
	case status == http.StatusRequestTimeout,
		status == http.StatusTooEarly,
		status == http.StatusTooManyRequests:
		return Transient
	case status >= 500 && status <= 599:
		return Transient
	default:
		return Permanent
	}
}

// ClassifyError определяет класс ошибки отправки.
func ClassifyError(err error) Class {
	if err == nil {
		return Transient
	}

	var providerErr *ProviderError
	if errors.As(err, &providerErr) {
		return providerErr.Class
	}
	if errors.Is(err, ErrInvalidMessage) || errors.Is(err, ErrRedirect) {
		return Permanent
	}
	if errors.Is(err, webhookguard.ErrBlockedAddress) {
		return Permanent
	}

	var netErr net.Error
	if errors.As(err, &netErr) {
		return Transient
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return Transient
	}
	return Transient
}
