package broker

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/rabbitmq/amqp091-go"
)

func TestUnroutableError(t *testing.T) {
	err := &UnroutableError{
		Exchange:   ExchangeDelivery,
		RoutingKey: "email",
		MessageID:  "3f2504e0-4f89-41d3-9a0c-0305e82c3301",
		ReplyCode:  312,
		ReplyText:  "NO_ROUTE",
	}

	if !errors.Is(err, ErrUnroutable) {
		t.Fatal("errors.Is(err, ErrUnroutable) = false, want true")
	}
	if errors.Is(err, ErrNotConfirmed) {
		t.Fatal("errors.Is(err, ErrNotConfirmed) = true, want false")
	}

	text := err.Error()
	for _, part := range []string{ExchangeDelivery, "email", err.MessageID, "312", "NO_ROUTE"} {
		if !strings.Contains(text, part) {
			t.Errorf("Error() = %q, missing %q", text, part)
		}
	}
}

func TestEnsureMessageID(t *testing.T) {
	t.Run("existing message id", func(t *testing.T) {
		publishing := amqp091.Publishing{
			MessageId: "existing-id",
			Headers: amqp091.Table{
				HeaderMessageID: "header-id",
			},
		}

		if got := ensureMessageID(&publishing); got != "existing-id" {
			t.Errorf("ensureMessageID() = %q, want %q", got, "existing-id")
		}
		if publishing.MessageId != "existing-id" {
			t.Errorf("MessageId = %q, want %q", publishing.MessageId, "existing-id")
		}
	})

	t.Run("header message id", func(t *testing.T) {
		publishing := amqp091.Publishing{
			Headers: amqp091.Table{
				HeaderMessageID: "header-id",
			},
		}

		if got := ensureMessageID(&publishing); got != "header-id" {
			t.Errorf("ensureMessageID() = %q, want %q", got, "header-id")
		}
		if publishing.MessageId != "header-id" {
			t.Errorf("MessageId = %q, want %q", publishing.MessageId, "header-id")
		}
	})

	t.Run("generated message id", func(t *testing.T) {
		publishing := amqp091.Publishing{
			Headers: amqp091.Table{
				HeaderMessageID: "",
			},
		}

		got := ensureMessageID(&publishing)
		if got == "" {
			t.Fatal("ensureMessageID() = empty string, want uuid")
		}
		if publishing.MessageId != got {
			t.Errorf("MessageId = %q, want %q", publishing.MessageId, got)
		}
		if _, err := uuid.Parse(got); err != nil {
			t.Errorf("ensureMessageID() = %q, want valid uuid: %v", got, err)
		}
	})

	t.Run("generated for non-string header", func(t *testing.T) {
		publishing := amqp091.Publishing{
			Headers: amqp091.Table{
				HeaderMessageID: int32(42),
			},
		}

		got := ensureMessageID(&publishing)
		if _, err := uuid.Parse(got); err != nil {
			t.Errorf("ensureMessageID() = %q, want valid uuid: %v", got, err)
		}
	})
}

func TestNewPublisherRejectsUnavailableConnection(t *testing.T) {
	tests := []struct {
		name string
		conn *Connection
	}{
		{name: "nil connection", conn: nil},
		{name: "closed connection", conn: &Connection{}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			publisher, err := NewPublisher(test.conn)
			if publisher != nil {
				t.Errorf("NewPublisher() publisher = %v, want nil", publisher)
			}
			if !errors.Is(err, ErrBrokerUnavailable) {
				t.Errorf("NewPublisher() error = %v, want ErrBrokerUnavailable", err)
			}
		})
	}
}

func TestPublisherPublishAfterClose(t *testing.T) {
	publisher := &Publisher{closed: true}

	err := publisher.Publish(
		context.Background(),
		ExchangeDelivery,
		"email",
		amqp091.Publishing{Body: []byte("secret body")},
	)
	if !errors.Is(err, ErrBrokerUnavailable) {
		t.Fatalf("Publish() error = %v, want ErrBrokerUnavailable", err)
	}
	if strings.Contains(err.Error(), "secret body") {
		t.Errorf("Publish() error leaks body: %v", err)
	}
}
