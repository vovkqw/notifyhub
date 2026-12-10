package broker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/rabbitmq/amqp091-go"
)

func TestOutcomeString(t *testing.T) {
	tests := []struct {
		name    string
		outcome Outcome
		want    string
	}{
		{name: "ack", outcome: Ack, want: "ack"},
		{name: "nack drop", outcome: NackDrop, want: "nack_drop"},
		{name: "invalid", outcome: Outcome(42), want: "unknown"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := test.outcome.String(); got != test.want {
				t.Errorf("Outcome(%d).String() = %q, want %q", test.outcome, got, test.want)
			}
		})
	}
}

func TestDeliveryMetadataFrom(t *testing.T) {
	t.Run("proper headers", func(t *testing.T) {
		delivery := amqp091.Delivery{
			MessageId: "fallback-message-id",
			Headers: amqp091.Table{
				HeaderMessageID:      "header-message-id",
				HeaderNotificationID: "header-notification-id",
				HeaderChannel:        "email",
				HeaderAttempt:        int32(3),
			},
		}

		got := deliveryMetadataFrom(delivery)
		want := deliveryMetadata{
			messageID:      "header-message-id",
			notificationID: "header-notification-id",
			channel:        "email",
			attempt:        3,
		}
		if got != want {
			t.Errorf("deliveryMetadataFrom() = %#v, want %#v", got, want)
		}
	})

	t.Run("missing headers fall back to message id", func(t *testing.T) {
		delivery := amqp091.Delivery{
			MessageId: "fallback-message-id",
		}

		got := deliveryMetadataFrom(delivery)
		want := deliveryMetadata{messageID: "fallback-message-id"}
		if got != want {
			t.Errorf("deliveryMetadataFrom() = %#v, want %#v", got, want)
		}
	})

	t.Run("mistyped headers are ignored", func(t *testing.T) {
		delivery := amqp091.Delivery{
			MessageId: "fallback-message-id",
			Headers: amqp091.Table{
				HeaderMessageID:      int32(1),
				HeaderNotificationID: int32(2),
				HeaderChannel:        int32(3),
				HeaderAttempt:        "4",
			},
		}

		got := deliveryMetadataFrom(delivery)
		want := deliveryMetadata{messageID: "fallback-message-id"}
		if got != want {
			t.Errorf("deliveryMetadataFrom() = %#v, want %#v", got, want)
		}
	})

	t.Run("int64 attempt", func(t *testing.T) {
		delivery := amqp091.Delivery{
			Headers: amqp091.Table{
				HeaderAttempt: int64(7),
			},
		}

		if got := deliveryMetadataFrom(delivery).attempt; got != 7 {
			t.Errorf("attempt = %d, want 7", got)
		}
	})
}

func TestConsumerLogDeliveryHidesBody(t *testing.T) {
	var output bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	consumer := &Consumer{logger: logger}

	const (
		body        = "secret body that must not be logged"
		secretValue = "secret header value"
	)
	delivery := amqp091.Delivery{
		MessageId: "fallback-message-id",
		Body:      []byte(body),
		Headers: amqp091.Table{
			HeaderMessageID:      "header-message-id",
			HeaderNotificationID: "header-notification-id",
			HeaderChannel:        "email",
			HeaderAttempt:        int32(2),
			"x-secret":           secretValue,
		},
	}

	consumer.logDelivery(context.Background(), delivery, NackDrop, 12*time.Millisecond)
	logged := output.String()

	for _, value := range []string{body, secretValue} {
		if strings.Contains(logged, value) {
			t.Errorf("log contains sensitive value %q: %s", value, logged)
		}
	}
	for _, want := range []string{
		`"message_id":"header-message-id"`,
		`"notification_id":"header-notification-id"`,
		`"channel":"email"`,
		`"attempt":2`,
		`"outcome":"nack_drop"`,
		`"duration_ms":12`,
	} {
		if !strings.Contains(logged, want) {
			t.Errorf("log does not contain %q: %s", want, logged)
		}
	}
}

func TestConsumerInvokeHandlerRecoversPanic(t *testing.T) {
	var output bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	consumer := &Consumer{
		logger: logger,
		handler: func(context.Context, amqp091.Delivery) Outcome {
			panic("sensitive panic value")
		},
	}
	delivery := amqp091.Delivery{
		MessageId: "fallback-message-id",
		Headers: amqp091.Table{
			HeaderMessageID:      "panic-message-id",
			HeaderNotificationID: "panic-notification-id",
			HeaderChannel:        "webhook",
			HeaderAttempt:        int32(4),
		},
	}

	outcome := consumer.invokeHandler(context.Background(), delivery)
	if outcome != NackDrop {
		t.Errorf("invokeHandler() = %v, want %v", outcome, NackDrop)
	}

	logged := output.String()
	for _, want := range []string{
		`"message_id":"panic-message-id"`,
		`"notification_id":"panic-notification-id"`,
		`"channel":"webhook"`,
		`"attempt":4`,
		`"panic_type":"string"`,
	} {
		if !strings.Contains(logged, want) {
			t.Errorf("log does not contain %q: %s", want, logged)
		}
	}
	if strings.Contains(logged, "sensitive panic value") {
		t.Errorf("log contains panic value: %s", logged)
	}
}

func TestNewConsumerRejectsInvalidArguments(t *testing.T) {
	handler := func(context.Context, amqp091.Delivery) Outcome {
		return Ack
	}

	tests := []struct {
		name     string
		conn     *Connection
		queue    string
		prefetch int
		handler  Handler
		want     error
	}{
		{
			name:     "nil connection",
			queue:    "notify.delivery.email",
			prefetch: 1,
			handler:  handler,
			want:     ErrInvalidArgument,
		},
		{
			name:     "empty queue",
			conn:     &Connection{},
			prefetch: 1,
			handler:  handler,
			want:     ErrInvalidArgument,
		},
		{
			name:    "zero prefetch",
			conn:    &Connection{},
			queue:   "notify.delivery.email",
			handler: handler,
			want:    ErrInvalidArgument,
		},
		{
			name:     "negative prefetch",
			conn:     &Connection{},
			queue:    "notify.delivery.email",
			prefetch: -1,
			handler:  handler,
			want:     ErrInvalidArgument,
		},
		{
			name:     "too large prefetch",
			conn:     &Connection{},
			queue:    "notify.delivery.email",
			prefetch: 65536,
			handler:  handler,
			want:     ErrInvalidArgument,
		},
		{
			name:     "nil handler",
			conn:     &Connection{},
			queue:    "notify.delivery.email",
			prefetch: 1,
			want:     ErrInvalidArgument,
		},
		{
			name:     "closed connection",
			conn:     &Connection{},
			queue:    "notify.delivery.email",
			prefetch: 1,
			handler:  handler,
			want:     ErrBrokerUnavailable,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			consumer, err := NewConsumer(
				test.conn,
				test.queue,
				test.prefetch,
				test.handler,
				nil,
			)
			if consumer != nil {
				t.Errorf("NewConsumer() consumer = %#v, want nil", consumer)
			}
			if !errors.Is(err, test.want) {
				t.Errorf("NewConsumer() error = %v, want %v", err, test.want)
			}
		})
	}
}

func TestErrConsumerClosed(t *testing.T) {
	if got := ErrConsumerClosed.Error(); got != "consumer closed" {
		t.Errorf("ErrConsumerClosed.Error() = %q, want %q", got, "consumer closed")
	}

	wrapped := fmt.Errorf("run: %w", ErrConsumerClosed)
	if !errors.Is(wrapped, ErrConsumerClosed) {
		t.Errorf("errors.Is(%v, ErrConsumerClosed) = false, want true", wrapped)
	}
	if errors.Is(ErrConsumerClosed, ErrConsumerCanceled) {
		t.Error("ErrConsumerClosed must not match ErrConsumerCanceled")
	}
}

func TestConsumerCloseBeforeRun(t *testing.T) {
	consumer := &Consumer{
		stop: make(chan struct{}),
		done: make(chan struct{}),
	}

	if err := consumer.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if err := consumer.Close(); err != nil {
		t.Fatalf("second Close() error = %v", err)
	}
	if err := consumer.Run(context.Background()); !errors.Is(err, ErrConsumerClosed) {
		t.Errorf("Run() error = %v, want %v", err, ErrConsumerClosed)
	}
}
