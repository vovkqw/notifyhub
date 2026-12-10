package email

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/textproto"

	"github.com/wneessen/go-mail"
)

// Class - класс ошибки отправки.
type Class uint8

const (
	// ClassTransient - ошибку можно повторить.
	ClassTransient Class = iota
	// ClassPermanent - повтор не поможет.
	ClassPermanent
)

var (
	// ErrInvalidMessage - некорректное сообщение.
	ErrInvalidMessage = errors.New("invalid email message")
	// ErrInvalidAddress - некорректный email-адрес.
	ErrInvalidAddress = errors.New("invalid email address")
	// ErrMessageTooLarge - тело письма превышает MaxMessageBytes.
	ErrMessageTooLarge = errors.New("email message too large")
)

// SendError - ошибка отправки с классом и кодом провайдера.
type SendError struct {
	Class Class
	Code  int
	Err   error
}

// Error возвращает текстовое описание ошибки.
func (e *SendError) Error() string {
	if e == nil {
		return ""
	}
	class := "transient"
	if e.Class == ClassPermanent {
		class = "permanent"
	}
	if e.Err == nil {
		return fmt.Sprintf("email send failed: class=%s code=%d", class, e.Code)
	}
	return fmt.Sprintf("email send failed: class=%s code=%d: %v", class, e.Code, e.Err)
}

// Unwrap возвращает исходную ошибку.
func (e *SendError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Classify определяет класс ошибки отправки.
func Classify(err error) Class {
	if err == nil {
		return ClassTransient
	}

	var ownErr *SendError
	if errors.As(err, &ownErr) {
		return ownErr.Class
	}

	if errors.Is(err, ErrInvalidMessage) ||
		errors.Is(err, ErrInvalidAddress) ||
		errors.Is(err, ErrMessageTooLarge) {
		return ClassPermanent
	}

	var smtpErr *textproto.Error
	if errors.As(err, &smtpErr) {
		switch {
		case smtpErr.Code >= 400 && smtpErr.Code < 500:
			return ClassTransient
		case smtpErr.Code >= 500 && smtpErr.Code < 600:
			return ClassPermanent
		}
	}

	var sendErr *mail.SendError
	if errors.As(err, &sendErr) {
		code := sendErr.ErrorCode()
		switch {
		case code >= 400 && code < 500:
			return ClassTransient
		case code >= 500 && code < 600:
			return ClassPermanent
		}
		if sendErr.IsTemp() {
			return ClassTransient
		}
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
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return ClassTransient
	}

	return ClassTransient
}

// ErrorCode извлекает SMTP-код из textproto или go-mail ошибки.
func ErrorCode(err error) int {
	if err == nil {
		return 0
	}

	var ownErr *SendError
	if errors.As(err, &ownErr) && ownErr.Code != 0 {
		return ownErr.Code
	}

	var smtpErr *textproto.Error
	if errors.As(err, &smtpErr) {
		return smtpErr.Code
	}
	var sendErr *mail.SendError
	if errors.As(err, &sendErr) {
		return sendErr.ErrorCode()
	}
	return 0
}

// IsTransient сообщает, что ошибку можно повторить.
func IsTransient(err error) bool {
	return err != nil && Classify(err) == ClassTransient
}

// IsPermanent сообщает, что повтор ошибки не поможет.
func IsPermanent(err error) bool {
	return err != nil && Classify(err) == ClassPermanent
}
