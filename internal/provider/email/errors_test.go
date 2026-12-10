package email

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/textproto"
	"testing"
)

type timeoutError struct{}

func (timeoutError) Error() string   { return "i/o timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }

func TestClassify(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want Class
	}{
		{
			name: "textproto 451",
			err:  &textproto.Error{Code: 451, Msg: "try later"},
			want: ClassTransient,
		},
		{
			name: "textproto 550",
			err:  &textproto.Error{Code: 550, Msg: "mailbox unavailable"},
			want: ClassPermanent,
		},
		{
			name: "wrapped textproto 421",
			err:  fmt.Errorf("send failed: %w", &textproto.Error{Code: 421, Msg: "service unavailable"}),
			want: ClassTransient,
		},
		{
			name: "wrapped textproto 554",
			err:  fmt.Errorf("send failed: %w", &textproto.Error{Code: 554, Msg: "rejected"}),
			want: ClassPermanent,
		},
		{
			name: "context deadline",
			err:  context.DeadlineExceeded,
			want: ClassTransient,
		},
		{
			name: "wrapped context deadline",
			err:  fmt.Errorf("dial: %w", context.DeadlineExceeded),
			want: ClassTransient,
		},
		{
			name: "net timeout",
			err:  timeoutError{},
			want: ClassTransient,
		},
		{
			name: "dns error",
			err:  &net.DNSError{Err: "no such host", Name: "example.com"},
			want: ClassTransient,
		},
		{
			name: "connection refused",
			err:  &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")},
			want: ClassTransient,
		},
		{
			name: "unknown",
			err:  errors.New("unexpected failure"),
			want: ClassTransient,
		},
		{
			name: "invalid address",
			err:  fmt.Errorf("%w: bad", ErrInvalidAddress),
			want: ClassPermanent,
		},
		{
			name: "invalid message",
			err:  fmt.Errorf("%w: empty", ErrInvalidMessage),
			want: ClassPermanent,
		},
		{
			name: "too large",
			err:  fmt.Errorf("%w: 2 MiB", ErrMessageTooLarge),
			want: ClassPermanent,
		},
		{
			name: "send error wraps permanent",
			err:  &SendError{Class: ClassPermanent, Err: ErrInvalidMessage},
			want: ClassPermanent,
		},
		{
			name: "send error class permanent generic error",
			err:  &SendError{Class: ClassPermanent, Code: 550, Err: errors.New("rejected")},
			want: ClassPermanent,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Classify(tt.err); got != tt.want {
				t.Fatalf("Classify() = %v, want %v", got, tt.want)
			}
			if got := IsTransient(tt.err); got != (tt.want == ClassTransient) {
				t.Fatalf("IsTransient() = %v", got)
			}
			if got := IsPermanent(tt.err); got != (tt.want == ClassPermanent) {
				t.Fatalf("IsPermanent() = %v", got)
			}
		})
	}
}

func TestClassifyNil(t *testing.T) {
	if IsTransient(nil) {
		t.Fatal("IsTransient(nil) = true")
	}
	if IsPermanent(nil) {
		t.Fatal("IsPermanent(nil) = true")
	}
}

func TestErrorCode(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want int
	}{
		{name: "nil", want: 0},
		{
			name: "textproto",
			err:  &textproto.Error{Code: 451, Msg: "try later"},
			want: 451,
		},
		{
			name: "wrapped textproto",
			err:  fmt.Errorf("send failed: %w", &textproto.Error{Code: 550, Msg: "rejected"}),
			want: 550,
		},
		{
			name: "send error code",
			err:  &SendError{Class: ClassPermanent, Code: 550, Err: errors.New("rejected")},
			want: 550,
		},
		{name: "unknown", err: errors.New("boom"), want: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ErrorCode(tt.err); got != tt.want {
				t.Fatalf("ErrorCode() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestSendErrorUnwrap(t *testing.T) {
	err := &SendError{Class: ClassPermanent, Code: 0, Err: ErrInvalidAddress}
	if !errors.Is(err, ErrInvalidAddress) {
		t.Fatal("SendError does not unwrap to ErrInvalidAddress")
	}
	if !IsPermanent(err) {
		t.Fatal("SendError with ErrInvalidAddress is not permanent")
	}
	if got := err.Error(); got == "" {
		t.Fatal("SendError.Error() is empty")
	}
}
