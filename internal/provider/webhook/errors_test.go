package webhook

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
)

type timeoutError struct{}

func (timeoutError) Error() string   { return "i/o timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }

func TestClassifyStatus(t *testing.T) {
	tests := []struct {
		status int
		want   Class
	}{
		{status: 200, want: Permanent},
		{status: 204, want: Permanent},
		{status: 301, want: Permanent},
		{status: 400, want: Permanent},
		{status: 404, want: Permanent},
		{status: 408, want: Transient},
		{status: 425, want: Transient},
		{status: 429, want: Transient},
		{status: 500, want: Transient},
		{status: 503, want: Transient},
		{status: 599, want: Transient},
		{status: 600, want: Permanent},
	}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("%d", tt.status), func(t *testing.T) {
			if got := ClassifyStatus(tt.status); got != tt.want {
				t.Fatalf("ClassifyStatus(%d) = %v, want %v", tt.status, got, tt.want)
			}
		})
	}
}

func TestClassifyError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want Class
	}{
		{name: "nil", err: nil, want: Transient},
		{
			name: "provider error transient",
			err:  &ProviderError{Class: Transient},
			want: Transient,
		},
		{
			name: "provider error permanent",
			err:  &ProviderError{Class: Permanent},
			want: Permanent,
		},
		{
			name: "wrapped provider error",
			err:  fmt.Errorf("send: %w", &ProviderError{Class: Permanent}),
			want: Permanent,
		},
		{
			name: "invalid message",
			err:  fmt.Errorf("%w: secret is empty", ErrInvalidMessage),
			want: Permanent,
		},
		{
			name: "redirect",
			err:  fmt.Errorf("%w: host changed", ErrRedirect),
			want: Permanent,
		},
		{
			name: "context deadline",
			err:  context.DeadlineExceeded,
			want: Transient,
		},
		{
			name: "wrapped context deadline",
			err:  fmt.Errorf("request: %w", context.DeadlineExceeded),
			want: Transient,
		},
		{
			name: "context canceled",
			err:  context.Canceled,
			want: Transient,
		},
		{
			name: "net timeout",
			err:  timeoutError{},
			want: Transient,
		},
		{
			name: "dns error",
			err:  &net.DNSError{Err: "no such host", Name: "example.com"},
			want: Transient,
		},
		{
			name: "connection refused",
			err:  &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")},
			want: Transient,
		},
		{
			name: "unknown error",
			err:  errors.New("unexpected failure"),
			want: Transient,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ClassifyError(tt.err); got != tt.want {
				t.Fatalf("ClassifyError() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestProviderError(t *testing.T) {
	var nilErr *ProviderError
	if nilErr.Error() != "" {
		t.Fatalf("nil ProviderError.Error() = %q", nilErr.Error())
	}
	if nilErr.Unwrap() != nil {
		t.Fatal("nil ProviderError.Unwrap() != nil")
	}

	cause := ErrInvalidMessage
	err := &ProviderError{
		Class:      Permanent,
		StatusCode: 400,
		Message:    "bad request",
		Cause:      cause,
	}
	if err.Error() == "" {
		t.Fatal("ProviderError.Error() is empty")
	}
	if !errors.Is(err, ErrInvalidMessage) {
		t.Fatal("ProviderError does not unwrap cause")
	}
	if got := err.Unwrap(); !errors.Is(got, cause) {
		t.Fatalf("ProviderError.Unwrap() = %v, want %v", got, cause)
	}

	withoutMessage := &ProviderError{Class: Transient, StatusCode: 503, Cause: errors.New("boom")}
	if withoutMessage.Error() == "" {
		t.Fatal("ProviderError.Error() without message is empty")
	}
	withoutBoth := &ProviderError{Class: Transient}
	if withoutBoth.Error() == "" {
		t.Fatal("ProviderError.Error() without cause is empty")
	}
}
