package worker

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/textproto"
	"strings"
	"testing"

	"github.com/vovkqw/notifyhub/internal/notification"
	"github.com/vovkqw/notifyhub/internal/provider/email"
	"github.com/vovkqw/notifyhub/internal/provider/webhook"
	webhookguard "github.com/vovkqw/notifyhub/internal/webhook"
)

type classifyTimeoutError struct{}

func (classifyTimeoutError) Error() string   { return "i/o timeout" }
func (classifyTimeoutError) Timeout() bool   { return true }
func (classifyTimeoutError) Temporary() bool { return true }

func TestClassStringValue(t *testing.T) {
	tests := []struct {
		name  string
		class Class
		want  string
	}{
		{name: "transient", class: ClassTransient, want: "transient"},
		{name: "permanent", class: ClassPermanent, want: "permanent"},
		{name: "canceled", class: ClassCanceled, want: "canceled"},
		{name: "unknown", class: Class(99), want: "unknown"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.class.String(); got != tc.want {
				t.Fatalf("String() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestClassifyErrorClasses(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want Class
	}{
		{name: "nil", err: nil, want: ClassTransient},
		{name: "unknown", err: errors.New("unexpected failure"), want: ClassTransient},
		{
			name: "email textproto 451",
			err:  &textproto.Error{Code: 451, Msg: "try later"},
			want: ClassTransient,
		},
		{
			name: "email send error transient",
			err:  &email.SendError{Class: email.ClassTransient, Code: 451, Err: errors.New("try later")},
			want: ClassTransient,
		},
		{
			name: "email textproto 550",
			err:  &textproto.Error{Code: 550, Msg: "mailbox unavailable"},
			want: ClassPermanent,
		},
		{
			name: "email invalid address",
			err:  fmt.Errorf("%w: bad", email.ErrInvalidAddress),
			want: ClassPermanent,
		},
		{
			name: "email invalid message",
			err:  fmt.Errorf("%w: bad", email.ErrInvalidMessage),
			want: ClassPermanent,
		},
		{
			name: "email message too large",
			err:  fmt.Errorf("%w: too large", email.ErrMessageTooLarge),
			want: ClassPermanent,
		},
		{
			name: "email send error permanent",
			err:  &email.SendError{Class: email.ClassPermanent, Code: 550, Err: errors.New("rejected")},
			want: ClassPermanent,
		},
		{
			name: "email send error class wins",
			err:  &email.SendError{Class: email.ClassPermanent, Err: context.DeadlineExceeded},
			want: ClassPermanent,
		},
		{
			name: "webhook 500",
			err:  &webhook.ProviderError{Class: webhook.Transient, StatusCode: 500},
			want: ClassTransient,
		},
		{
			name: "webhook 429",
			err:  &webhook.ProviderError{Class: webhook.Transient, StatusCode: 429},
			want: ClassTransient,
		},
		{
			name: "webhook 408",
			err:  &webhook.ProviderError{Class: webhook.Transient, StatusCode: 408},
			want: ClassTransient,
		},
		{
			name: "webhook 400",
			err:  &webhook.ProviderError{Class: webhook.Permanent, StatusCode: 400},
			want: ClassPermanent,
		},
		{
			name: "webhook 403",
			err:  &webhook.ProviderError{Class: webhook.Permanent, StatusCode: 403},
			want: ClassPermanent,
		},
		{
			name: "webhook invalid message",
			err:  fmt.Errorf("%w: bad", webhook.ErrInvalidMessage),
			want: ClassPermanent,
		},
		{
			name: "webhook redirect",
			err:  fmt.Errorf("%w: host changed", webhook.ErrRedirect),
			want: ClassPermanent,
		},
		{
			name: "webhook guard blocked",
			err:  fmt.Errorf("%w: 10.0.0.1", webhookguard.ErrBlockedAddress),
			want: ClassPermanent,
		},
		{name: "context deadline", err: context.DeadlineExceeded, want: ClassTransient},
		{name: "context canceled", err: context.Canceled, want: ClassTransient},
		{
			name: "wrapped context deadline",
			err:  fmt.Errorf("dial: %w", context.DeadlineExceeded),
			want: ClassTransient,
		},
		{name: "network timeout", err: classifyTimeoutError{}, want: ClassTransient},
		{
			name: "dns error",
			err:  &net.DNSError{Err: "no such host", Name: "example.com"},
			want: ClassTransient,
		},
		{
			name: "op error",
			err:  &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")},
			want: ClassTransient,
		},
		{name: "endpoint disabled", err: notification.ErrEndpointDisabled, want: ClassPermanent},
		{name: "endpoint not found", err: notification.ErrEndpointNotFound, want: ClassPermanent},
		{name: "template not found", err: notification.ErrTemplateNotFound, want: ClassPermanent},
		{name: "invalid argument", err: notification.ErrInvalidArgument, want: ClassPermanent},
		{name: "delivery canceled", err: ErrDeliveryCanceled, want: ClassCanceled},
		{
			name: "wrapped delivery canceled",
			err:  fmt.Errorf("state: %w", ErrDeliveryCanceled),
			want: ClassCanceled,
		},
		{
			name: "wrapped permanent failure",
			err:  fmt.Errorf("outer: %w", newPermanentFailure("email_invalid", errors.New("bad address"))),
			want: ClassPermanent,
		},
		{
			name: "classified transient wins over 5xx",
			err:  newTransientFailure("retry_later", &textproto.Error{Code: 550, Msg: "rejected"}),
			want: ClassTransient,
		},
		{
			name: "classified canceled wins",
			err:  newCanceledFailure("delivery_canceled", context.DeadlineExceeded),
			want: ClassCanceled,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := Classify(tc.err); got != tc.want {
				t.Fatalf("Classify() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestClassifiedFailureWrappers(t *testing.T) {
	cause := errors.New("cause text")
	tests := []struct {
		name       string
		err        error
		wantClass  Class
		wantReason string
	}{
		{
			name:       "permanent",
			err:        newPermanentFailure("bad_input", cause),
			wantClass:  ClassPermanent,
			wantReason: "bad_input",
		},
		{
			name:       "transient",
			err:        newTransientFailure("retry_later", cause),
			wantClass:  ClassTransient,
			wantReason: "retry_later",
		},
		{
			name:       "canceled",
			err:        newCanceledFailure("delivery_canceled", cause),
			wantClass:  ClassCanceled,
			wantReason: "delivery_canceled",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := Classify(tc.err); got != tc.wantClass {
				t.Fatalf("Classify() = %v, want %v", got, tc.wantClass)
			}
			if got := failureReason(tc.err); got != tc.wantReason {
				t.Fatalf("failureReason() = %q, want %q", got, tc.wantReason)
			}
			if got := tc.err.Error(); got != cause.Error() {
				t.Fatalf("Error() = %q, want %q", got, cause.Error())
			}
			if !errors.Is(tc.err, cause) {
				t.Fatal("errors.Is() does not reach cause")
			}
		})
	}
}

func TestFailureReasonFallbacks(t *testing.T) {
	cause := errors.New("cause text")

	if got := failureReason(nil); got != "unclassified" {
		t.Fatalf("failureReason(nil) = %q, want unclassified", got)
	}
	if got := failureReason(cause); got != "unclassified" {
		t.Fatalf("failureReason(plain) = %q, want unclassified", got)
	}

	wrapped := fmt.Errorf("outer: %w", newPermanentFailure("wrapped_reason", cause))
	if got := failureReason(wrapped); got != "wrapped_reason" {
		t.Fatalf("failureReason(wrapped) = %q, want wrapped_reason", got)
	}

	nilCause := newTransientFailure("retry_later", nil)
	if got := nilCause.Error(); got != "retry_later" {
		t.Fatalf("Error() = %q, want retry_later", got)
	}
}

func TestNewProviderFailureReasons(t *testing.T) {
	tests := []struct {
		name       string
		cause      error
		wantClass  Class
		wantReason string
		wantIs     error
	}{
		{
			name:       "email smtp 5xx",
			cause:      &email.SendError{Class: email.ClassPermanent, Code: 550, Err: errors.New("mailbox unavailable")},
			wantClass:  ClassPermanent,
			wantReason: "smtp_5xx",
		},
		{
			name:       "email smtp 4xx",
			cause:      &email.SendError{Class: email.ClassTransient, Code: 451, Err: errors.New("try later")},
			wantClass:  ClassTransient,
			wantReason: "smtp_4xx",
		},
		{
			name:       "email invalid address",
			cause:      &email.SendError{Class: email.ClassPermanent, Err: email.ErrInvalidAddress},
			wantClass:  ClassPermanent,
			wantReason: "email_invalid",
			wantIs:     email.ErrInvalidAddress,
		},
		{
			name:       "email timeout",
			cause:      &email.SendError{Class: email.ClassTransient, Err: context.DeadlineExceeded},
			wantClass:  ClassTransient,
			wantReason: "email_timeout",
			wantIs:     context.DeadlineExceeded,
		},
		{
			name: "email network",
			cause: &email.SendError{
				Class: email.ClassTransient,
				Err: &net.OpError{
					Op:  "dial",
					Net: "tcp",
					Err: errors.New("connection refused"),
				},
			},
			wantClass:  ClassTransient,
			wantReason: "email_network",
		},
		{
			name:       "email generic",
			cause:      &email.SendError{Class: email.ClassTransient, Err: errors.New("unexpected")},
			wantClass:  ClassTransient,
			wantReason: "email_error",
		},
		{
			name:       "email textproto 5xx",
			cause:      &textproto.Error{Code: 554, Msg: "rejected"},
			wantClass:  ClassPermanent,
			wantReason: "smtp_5xx",
		},
		{
			name:       "webhook 5xx",
			cause:      &webhook.ProviderError{Class: webhook.Transient, StatusCode: 500},
			wantClass:  ClassTransient,
			wantReason: "http_5xx",
		},
		{
			name:       "webhook retryable 429",
			cause:      &webhook.ProviderError{Class: webhook.Transient, StatusCode: 429},
			wantClass:  ClassTransient,
			wantReason: "http_retryable",
		},
		{
			name:       "webhook retryable 408",
			cause:      &webhook.ProviderError{Class: webhook.Transient, StatusCode: 408},
			wantClass:  ClassTransient,
			wantReason: "http_retryable",
		},
		{
			name:       "webhook 4xx",
			cause:      &webhook.ProviderError{Class: webhook.Permanent, StatusCode: 403},
			wantClass:  ClassPermanent,
			wantReason: "http_4xx",
		},
		{
			name:       "webhook ssrf blocked",
			cause:      fmt.Errorf("%w: 127.0.0.1", webhookguard.ErrBlockedAddress),
			wantClass:  ClassPermanent,
			wantReason: "ssrf_blocked",
			wantIs:     webhookguard.ErrBlockedAddress,
		},
		{
			name:       "webhook invalid",
			cause:      fmt.Errorf("%w: bad", webhook.ErrInvalidMessage),
			wantClass:  ClassPermanent,
			wantReason: "webhook_invalid",
			wantIs:     webhook.ErrInvalidMessage,
		},
		{
			name:       "webhook redirect",
			cause:      fmt.Errorf("%w: host changed", webhook.ErrRedirect),
			wantClass:  ClassPermanent,
			wantReason: "webhook_invalid",
			wantIs:     webhook.ErrRedirect,
		},
		{
			name:       "webhook timeout",
			cause:      &webhook.ProviderError{Class: webhook.Transient, Cause: context.DeadlineExceeded},
			wantClass:  ClassTransient,
			wantReason: "webhook_timeout",
			wantIs:     context.DeadlineExceeded,
		},
		{
			name: "webhook network",
			cause: &webhook.ProviderError{
				Class: webhook.Transient,
				Cause: &net.OpError{
					Op:  "dial",
					Net: "tcp",
					Err: errors.New("connection refused"),
				},
			},
			wantClass:  ClassTransient,
			wantReason: "webhook_network",
		},
		{
			name:       "webhook generic",
			cause:      &webhook.ProviderError{Class: webhook.Transient},
			wantClass:  ClassTransient,
			wantReason: "webhook_error",
		},
	}

	const redactedMessage = "provider failure"

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := newProviderFailure(tc.cause, redactedMessage)
			if got := Classify(err); got != tc.wantClass {
				t.Fatalf("Classify() = %v, want %v", got, tc.wantClass)
			}
			if got := failureReason(err); got != tc.wantReason {
				t.Fatalf("failureReason() = %q, want %q", got, tc.wantReason)
			}
			if got := err.Error(); got != redactedMessage {
				t.Fatalf("Error() = %q, want %q", got, redactedMessage)
			}
			if !errors.Is(err, tc.cause) {
				t.Fatal("errors.Is() does not reach cause")
			}
			if tc.wantIs != nil && !errors.Is(err, tc.wantIs) {
				t.Fatalf("errors.Is() does not reach %v", tc.wantIs)
			}
		})
	}
}

func TestNewProviderFailureRedactsMessage(t *testing.T) {
	cause := errors.New("raw provider secret payload")
	err := newProviderFailure(cause, "redacted provider error")

	if got := err.Error(); got != "redacted provider error" {
		t.Fatalf("Error() = %q, want redacted provider error", got)
	}
	if strings.Contains(err.Error(), "secret") {
		t.Fatalf("Error() leaks provider text: %q", err.Error())
	}
	if !errors.Is(err, cause) {
		t.Fatal("errors.Is() does not reach cause")
	}
}

func TestNewProviderFailureMessageFallback(t *testing.T) {
	cause := &email.SendError{
		Class: email.ClassTransient,
		Code:  451,
		Err:   errors.New("try later"),
	}
	err := newProviderFailure(cause, "")

	if got, want := err.Error(), cause.Error(); got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}

	classifiedCause := newPermanentFailure("template_missing", errors.New("no template"))
	err = newProviderFailure(classifiedCause, "redacted")
	if got := failureReason(err); got != "template_missing" {
		t.Fatalf("failureReason() = %q, want template_missing", got)
	}
	if got := Classify(err); got != ClassPermanent {
		t.Fatalf("Classify() = %v, want %v", got, ClassPermanent)
	}

	err = newProviderFailure(nil, "")
	if got := Classify(err); got != ClassTransient {
		t.Fatalf("Classify(nil cause) = %v, want %v", got, ClassTransient)
	}
	if got := err.Error(); got == "" {
		t.Fatal("Error() is empty for nil cause and empty message")
	}
}
