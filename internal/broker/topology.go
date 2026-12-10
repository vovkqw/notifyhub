// Package broker объявляет топологию RabbitMQ и формат сообщений доставки.
package broker

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/rabbitmq/amqp091-go"

	"github.com/vovkqw/notifyhub/internal/notification"
)

// Имена exchange, заголовков сообщений и ограничения очередей.
const (
	ExchangeDelivery = "notify.delivery"
	ExchangeRetry    = "notify.retry"
	ExchangeDLX      = "notify.dlx"

	HeaderMessageID      = "x-message-id"
	HeaderNotificationID = "x-notification-id"
	HeaderChannel        = "x-channel"
	HeaderAttempt        = "x-attempt"
	HeaderTraceparent    = "traceparent"
	HeaderLastError      = "x-last-error"

	MessageVersion = 1

	DeliveryQueueMaxLength = 100000
	DeliveryLimit          = 20
	DLQMaxLength           = 10000
)

// topologyChannels задаёт порядок объявления каналов.
var topologyChannels = []notification.Channel{
	notification.ChannelEmail,
	notification.ChannelWebhook,
}

// Exchange - объявление exchange.
type Exchange struct {
	Name       string
	Kind       string
	Durable    bool
	AutoDelete bool
	Internal   bool
	Args       amqp091.Table
}

// Queue - объявление очереди.
type Queue struct {
	Name       string
	Durable    bool
	AutoDelete bool
	Exclusive  bool
	Args       amqp091.Table
}

// Binding - привязка очереди к exchange.
type Binding struct {
	Queue      string
	Exchange   string
	RoutingKey string
}

// Topology - полный набор exchange, очередей и привязок.
type Topology struct {
	Exchanges []Exchange
	Queues    []Queue
	Bindings  []Binding
}

// BuildTopology собирает топологию для указанных задержек повторов.
func BuildTopology(delays []time.Duration) (Topology, error) {
	if len(delays) == 0 {
		return Topology{}, fmt.Errorf("build topology: at least one delay is required")
	}

	labels := make(map[string]struct{}, len(delays))
	for i, delay := range delays {
		if delay < time.Millisecond {
			return Topology{}, fmt.Errorf("build topology: delay %s at index %d is less than 1ms", delay, i)
		}
		if i > 0 && delay <= delays[i-1] {
			return Topology{}, fmt.Errorf("build topology: delay %s at index %d must be greater than %s", delay, i, delays[i-1])
		}
		label := DelayLabel(delay)
		if _, ok := labels[label]; ok {
			return Topology{}, fmt.Errorf("build topology: duplicate delay label %q", label)
		}
		labels[label] = struct{}{}
	}

	topology := Topology{
		Exchanges: []Exchange{
			{Name: ExchangeDelivery, Kind: "direct", Durable: true},
			{Name: ExchangeRetry, Kind: "direct", Durable: true},
			{Name: ExchangeDLX, Kind: "direct", Durable: true},
		},
	}

	for _, channel := range topologyChannels {
		topology.Queues = append(topology.Queues, Queue{
			Name:    DeliveryQueue(channel),
			Durable: true,
			Args:    deliveryQueueArgs(channel),
		})
	}

	for _, channel := range topologyChannels {
		for _, delay := range delays {
			topology.Queues = append(topology.Queues, Queue{
				Name:    RetryQueue(channel, delay),
				Durable: true,
				Args:    retryQueueArgs(channel, delay),
			})
		}
	}

	for _, channel := range topologyChannels {
		topology.Queues = append(topology.Queues, Queue{
			Name:    DLQ(channel),
			Durable: true,
			Args:    dlqArgs(),
		})
	}

	for _, channel := range topologyChannels {
		topology.Bindings = append(topology.Bindings, Binding{
			Queue:      DeliveryQueue(channel),
			Exchange:   ExchangeDelivery,
			RoutingKey: string(channel),
		})
	}

	for _, channel := range topologyChannels {
		for _, delay := range delays {
			topology.Bindings = append(topology.Bindings, Binding{
				Queue:      RetryQueue(channel, delay),
				Exchange:   ExchangeRetry,
				RoutingKey: RetryRoutingKey(channel, delay),
			})
		}
	}

	for _, channel := range topologyChannels {
		topology.Bindings = append(topology.Bindings, Binding{
			Queue:      DLQ(channel),
			Exchange:   ExchangeDLX,
			RoutingKey: string(channel),
		})
	}

	return topology, nil
}

// Declare объявляет топологию в канале RabbitMQ.
func (t Topology) Declare(ch *amqp091.Channel) error {
	for _, exchange := range t.Exchanges {
		if err := ch.ExchangeDeclare(
			exchange.Name,
			exchange.Kind,
			exchange.Durable,
			exchange.AutoDelete,
			exchange.Internal,
			false,
			exchange.Args,
		); err != nil {
			return fmt.Errorf("declare exchange %q: %w", exchange.Name, err)
		}
	}

	for _, queue := range t.Queues {
		if _, err := ch.QueueDeclare(
			queue.Name,
			queue.Durable,
			queue.AutoDelete,
			queue.Exclusive,
			false,
			queue.Args,
		); err != nil {
			return fmt.Errorf("declare queue %q: %w", queue.Name, err)
		}
	}

	for _, binding := range t.Bindings {
		if err := ch.QueueBind(
			binding.Queue,
			binding.RoutingKey,
			binding.Exchange,
			false,
			nil,
		); err != nil {
			return fmt.Errorf(
				"declare binding %q to exchange %q with key %q: %w",
				binding.Queue,
				binding.Exchange,
				binding.RoutingKey,
				err,
			)
		}
	}

	return nil
}

// DeclareTopology объявляет топологию в канале RabbitMQ.
func DeclareTopology(ch *amqp091.Channel, topology Topology) error {
	return topology.Declare(ch)
}

// DeliveryQueue возвращает имя очереди доставки канала.
func DeliveryQueue(channel notification.Channel) string {
	return "notify.delivery." + string(channel)
}

// RetryQueue возвращает имя очереди повторов канала для задержки.
func RetryQueue(channel notification.Channel, delay time.Duration) string {
	return "notify.retry." + string(channel) + "." + DelayLabel(delay)
}

// DLQ возвращает имя очереди недоставленных сообщений канала.
func DLQ(channel notification.Channel) string {
	return "notify.dlq." + string(channel)
}

// RetryRoutingKey возвращает routing key очереди повторов.
func RetryRoutingKey(channel notification.Channel, delay time.Duration) string {
	return "retry." + string(channel) + "." + DelayLabel(delay)
}

// DelayLabel возвращает метку задержки для имён очередей и routing key.
func DelayLabel(delay time.Duration) string {
	switch {
	case delay > 0 && delay%time.Hour == 0:
		return strconv.FormatInt(int64(delay/time.Hour), 10) + "h"
	case delay > 0 && delay%time.Minute == 0:
		return strconv.FormatInt(int64(delay/time.Minute), 10) + "m"
	case delay > 0 && delay%time.Second == 0:
		return strconv.FormatInt(int64(delay/time.Second), 10) + "s"
	case delay > 0 && delay%time.Millisecond == 0:
		return strconv.FormatInt(int64(delay/time.Millisecond), 10) + "ms"
	case delay > 0 && delay%time.Microsecond == 0:
		return strconv.FormatInt(int64(delay/time.Microsecond), 10) + "us"
	default:
		return sanitizeLabel(delay.String())
	}
}

func sanitizeLabel(label string) string {
	var builder strings.Builder
	builder.Grow(len(label))
	for _, r := range strings.ToLower(label) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			builder.WriteRune(r)
			continue
		}
		builder.WriteByte('_')
	}
	return builder.String()
}

func deliveryQueueArgs(channel notification.Channel) amqp091.Table {
	return amqp091.Table{
		"x-queue-type":              "quorum",
		"x-dead-letter-exchange":    ExchangeDLX,
		"x-dead-letter-routing-key": string(channel),
		"x-delivery-limit":          int32(DeliveryLimit),
		"x-max-length":              int32(DeliveryQueueMaxLength),
		"x-overflow":                "reject-publish",
	}
}

func retryQueueArgs(channel notification.Channel, delay time.Duration) amqp091.Table {
	return amqp091.Table{
		"x-queue-type":              "quorum",
		"x-message-ttl":             int64(delay / time.Millisecond),
		"x-dead-letter-exchange":    ExchangeDelivery,
		"x-dead-letter-routing-key": string(channel),
	}
}

func dlqArgs() amqp091.Table {
	return amqp091.Table{
		"x-queue-type": "quorum",
		"x-max-length": int32(DLQMaxLength),
		"x-overflow":   "reject-publish",
	}
}
