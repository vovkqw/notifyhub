package worker

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/textproto"

	"github.com/wneessen/go-mail"

	"github.com/vovkqw/notifyhub/internal/notification"
	"github.com/vovkqw/notifyhub/internal/provider/email"
	"github.com/vovkqw/notifyhub/internal/provider/webhook"
	webhookguard "github.com/vovkqw/notifyhub/internal/webhook"
)

// Class - класс ошибки доставки.
type Class uint8

const (
	// ClassTransient - ошибку можно повторить.
	ClassTransient Class = iota
	// ClassPermanent - повтор не поможет.
	ClassPermanent
	// ClassCanceled - доставка отменена состоянием уведомления.
	ClassCanceled
)

// String возвращает текстовое имя класса.
func (c Class) String() string {
	switch c {
	case ClassTransient:
		return "transient"
	case ClassPermanent:
		return "permanent"
	case ClassCanceled:
		return "canceled"
	default:
		return "unknown"
	}
}

// ErrDeliveryCanceled помечает доставку, отменённую состоянием уведомления.
var ErrDeliveryCanceled = errors.New("delivery canceled")

const (
	reasonUnclassified   = "unclassified"
	reasonProviderError  = "provider_error"
	reasonSMTP5xx        = "smtp_5xx"
	reasonSMTP4xx        = "smtp_4xx"
	reasonEmailInvalid   = "email_invalid"
	reasonEmailTimeout   = "email_timeout"
	reasonEmailNetwork   = "email_network"
	reasonEmailError     = "email_error"
	reasonHTTP5xx        = "http_5xx"
	reasonHTTPRetryable  = "http_retryable"
	reasonHTTP4xx        = "http_4xx"
	reasonSSRFBlocked    = "ssrf_blocked"
	reasonWebhookInvalid = "webhook_invalid"
	reasonWebhookTimeout = "webhook_timeout"
	reasonWebhookNetwork = "webhook_network"
	reasonWebhookError   = "webhook_error"
)

// classifiedError - ошибка с явно заданным классом, причиной и безопасным текстом.
type classifiedError struct {
	class   Class
	reason  string
	cause   error
	message string
}

// Error возвращает безопасный текст ошибки.
func (e *classifiedError) Error() string {
	if e == nil {
		return ""
	}
	if e.message != "" {
		return e.message
	}
	if e.cause != nil {
		if text := e.cause.Error(); text != "" {
			return text
		}
	}
	return e.reason
}

// Unwrap возвращает исходную ошибку.
func (e *classifiedError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// Classify сопоставляет ошибку с классом доставки.
func Classify(err error) Class {
	if err == nil {
		return ClassTransient
	}

	var classified *classifiedError
	if errors.As(err, &classified) {
		return classified.class
	}

	if errors.Is(err, ErrDeliveryCanceled) {
		return ClassCanceled
	}

	if errors.Is(err, webhookguard.ErrBlockedAddress) ||
		errors.Is(err, webhook.ErrInvalidMessage) ||
		errors.Is(err, webhook.ErrRedirect) {
		return ClassPermanent
	}

	if errors.Is(err, email.ErrInvalidMessage) ||
		errors.Is(err, email.ErrInvalidAddress) ||
		errors.Is(err, email.ErrMessageTooLarge) {
		return ClassPermanent
	}

	var emailSendErr *email.SendError
	if errors.As(err, &emailSendErr) {
		if emailSendErr.Class == email.ClassPermanent {
			return ClassPermanent
		}
		return ClassTransient
	}

	var webhookProviderErr *webhook.ProviderError
	if errors.As(err, &webhookProviderErr) {
		if webhookProviderErr.Class == webhook.Permanent {
			return ClassPermanent
		}
		return ClassTransient
	}

	if email.IsPermanent(err) {
		return ClassPermanent
	}

	if errors.Is(err, notification.ErrEndpointDisabled) ||
		errors.Is(err, notification.ErrEndpointNotFound) ||
		errors.Is(err, notification.ErrTemplateNotFound) ||
		errors.Is(err, notification.ErrInvalidArgument) {
		return ClassPermanent
	}

	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return ClassTransient
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return ClassTransient
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return ClassTransient
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return ClassTransient
	}

	return ClassTransient
}

// newPermanentFailure создаёт ошибку с классом permanent.
func newPermanentFailure(reason string, cause error) error {
	return &classifiedError{class: ClassPermanent, reason: reason, cause: cause}
}

// newTransientFailure создаёт ошибку с классом transient.
func newTransientFailure(reason string, cause error) error {
	return &classifiedError{class: ClassTransient, reason: reason, cause: cause}
}

// newCanceledFailure создаёт ошибку с классом canceled.
func newCanceledFailure(reason string, cause error) error {
	return &classifiedError{class: ClassCanceled, reason: reason, cause: cause}
}

// newProviderFailure оборачивает ошибку провайдера, сохраняя причину и класс.
func newProviderFailure(cause error, message string) error {
	reason := failureReason(cause)
	if reason == reasonUnclassified {
		reason = providerFailureReason(cause)
	}

	return &classifiedError{
		class:   Classify(cause),
		reason:  reason,
		cause:   cause,
		message: message,
	}
}

// failureReason возвращает записанную причину классификации.
func failureReason(err error) string {
	for err != nil {
		var classified *classifiedError
		if !errors.As(err, &classified) {
			break
		}
		if classified.reason != "" {
			return classified.reason
		}
		err = classified.cause
	}

	return reasonUnclassified
}

// providerFailureReason возвращает стабильный токен причины ошибки провайдера.
func providerFailureReason(err error) string {
	switch {
	case isWebhookFailure(err):
		return webhookFailureReason(err)
	case isEmailFailure(err):
		return emailFailureReason(err)
	default:
		return reasonProviderError
	}
}

// isWebhookFailure сообщает, что ошибка относится к webhook-провайдеру.
func isWebhookFailure(err error) bool {
	var providerErr *webhook.ProviderError
	if errors.As(err, &providerErr) {
		return true
	}

	return errors.Is(err, webhook.ErrInvalidMessage) ||
		errors.Is(err, webhook.ErrRedirect) ||
		errors.Is(err, webhookguard.ErrBlockedAddress)
}

// isEmailFailure сообщает, что ошибка относится к email-провайдеру.
func isEmailFailure(err error) bool {
	var sendErr *email.SendError
	if errors.As(err, &sendErr) {
		return true
	}
	var smtpErr *textproto.Error
	if errors.As(err, &smtpErr) {
		return true
	}
	var mailErr *mail.SendError
	if errors.As(err, &mailErr) {
		return true
	}

	return errors.Is(err, email.ErrInvalidMessage) ||
		errors.Is(err, email.ErrInvalidAddress) ||
		errors.Is(err, email.ErrMessageTooLarge)
}

// emailFailureReason определяет токен причины email-ошибки.
func emailFailureReason(err error) string {
	if errors.Is(err, email.ErrInvalidMessage) ||
		errors.Is(err, email.ErrInvalidAddress) ||
		errors.Is(err, email.ErrMessageTooLarge) {
		return reasonEmailInvalid
	}

	switch code := email.ErrorCode(err); {
	case code >= 500 && code <= 599:
		return reasonSMTP5xx
	case code >= 400 && code <= 499:
		return reasonSMTP4xx
	}

	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return reasonEmailTimeout
	}
	if isNetworkError(err) {
		return reasonEmailNetwork
	}

	return reasonEmailError
}

// webhookFailureReason определяет токен причины webhook-ошибки.
func webhookFailureReason(err error) string {
	if errors.Is(err, webhookguard.ErrBlockedAddress) {
		return reasonSSRFBlocked
	}
	if errors.Is(err, webhook.ErrInvalidMessage) || errors.Is(err, webhook.ErrRedirect) {
		return reasonWebhookInvalid
	}

	var providerErr *webhook.ProviderError
	if errors.As(err, &providerErr) {
		switch {
		case providerErr.StatusCode >= 500 && providerErr.StatusCode <= 599:
			return reasonHTTP5xx
		case providerErr.StatusCode == http.StatusRequestTimeout ||
			providerErr.StatusCode == http.StatusTooEarly ||
			providerErr.StatusCode == http.StatusTooManyRequests:
			return reasonHTTPRetryable
		case providerErr.StatusCode >= 400 && providerErr.StatusCode <= 499:
			return reasonHTTP4xx
		}
	}

	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return reasonWebhookTimeout
	}
	if isNetworkError(err) {
		return reasonWebhookNetwork
	}

	return reasonWebhookError
}

// isNetworkError сообщает, что ошибка относится к сетевому уровню.
func isNetworkError(err error) bool {
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return true
	}
	var opErr *net.OpError

	return errors.As(err, &opErr)
}
