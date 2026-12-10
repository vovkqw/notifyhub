package broker

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/rabbitmq/amqp091-go"

	"github.com/vovkqw/notifyhub/internal/notification"
)

func testDelays() []time.Duration {
	return []time.Duration{
		5 * time.Second,
		30 * time.Second,
		2 * time.Minute,
		10 * time.Minute,
	}
}

func mustBuildTopology(t *testing.T) Topology {
	t.Helper()
	topology, err := BuildTopology(testDelays())
	if err != nil {
		t.Fatalf("BuildTopology() error = %v", err)
	}
	return topology
}

func findQueue(t *testing.T, topology Topology, name string) Queue {
	t.Helper()
	for _, queue := range topology.Queues {
		if queue.Name == name {
			return queue
		}
	}
	t.Fatalf("queue %q not found", name)
	return Queue{}
}

func findBinding(t *testing.T, topology Topology, queue string) Binding {
	t.Helper()
	for _, binding := range topology.Bindings {
		if binding.Queue == queue {
			return binding
		}
	}
	t.Fatalf("binding for queue %q not found", queue)
	return Binding{}
}

func TestBuildTopologyDefaults(t *testing.T) {
	topology := mustBuildTopology(t)

	if len(topology.Exchanges) != 3 {
		t.Fatalf("exchanges = %d, want 3", len(topology.Exchanges))
	}
	if len(topology.Queues) != 12 {
		t.Fatalf("queues = %d, want 12", len(topology.Queues))
	}
	if len(topology.Bindings) != 12 {
		t.Fatalf("bindings = %d, want 12", len(topology.Bindings))
	}

	wantExchanges := []string{ExchangeDelivery, ExchangeRetry, ExchangeDLX}
	for i, want := range wantExchanges {
		exchange := topology.Exchanges[i]
		if exchange.Name != want {
			t.Errorf("exchange[%d].Name = %q, want %q", i, exchange.Name, want)
		}
		if exchange.Kind != "direct" {
			t.Errorf("exchange %q kind = %q, want direct", exchange.Name, exchange.Kind)
		}
		if !exchange.Durable {
			t.Errorf("exchange %q is not durable", exchange.Name)
		}
		if exchange.AutoDelete {
			t.Errorf("exchange %q is auto-delete", exchange.Name)
		}
		if exchange.Internal {
			t.Errorf("exchange %q is internal", exchange.Name)
		}
		if exchange.Args != nil {
			t.Errorf("exchange %q args = %v, want nil", exchange.Name, exchange.Args)
		}
	}

	wantQueues := []string{
		"notify.delivery.email",
		"notify.delivery.webhook",
		"notify.retry.email.5s",
		"notify.retry.email.30s",
		"notify.retry.email.2m",
		"notify.retry.email.10m",
		"notify.retry.webhook.5s",
		"notify.retry.webhook.30s",
		"notify.retry.webhook.2m",
		"notify.retry.webhook.10m",
		"notify.dlq.email",
		"notify.dlq.webhook",
	}
	for i, want := range wantQueues {
		queue := topology.Queues[i]
		if queue.Name != want {
			t.Errorf("queue[%d].Name = %q, want %q", i, queue.Name, want)
		}
		if !queue.Durable {
			t.Errorf("queue %q is not durable", queue.Name)
		}
		if queue.AutoDelete {
			t.Errorf("queue %q is auto-delete", queue.Name)
		}
		if queue.Exclusive {
			t.Errorf("queue %q is exclusive", queue.Name)
		}
		if queue.Args["x-queue-type"] != "quorum" {
			t.Errorf("queue %q type = %v, want quorum", queue.Name, queue.Args["x-queue-type"])
		}
	}

	wantBindings := []Binding{
		{Queue: "notify.delivery.email", Exchange: ExchangeDelivery, RoutingKey: "email"},
		{Queue: "notify.delivery.webhook", Exchange: ExchangeDelivery, RoutingKey: "webhook"},
		{Queue: "notify.retry.email.5s", Exchange: ExchangeRetry, RoutingKey: "retry.email.5s"},
		{Queue: "notify.retry.email.30s", Exchange: ExchangeRetry, RoutingKey: "retry.email.30s"},
		{Queue: "notify.retry.email.2m", Exchange: ExchangeRetry, RoutingKey: "retry.email.2m"},
		{Queue: "notify.retry.email.10m", Exchange: ExchangeRetry, RoutingKey: "retry.email.10m"},
		{Queue: "notify.retry.webhook.5s", Exchange: ExchangeRetry, RoutingKey: "retry.webhook.5s"},
		{Queue: "notify.retry.webhook.30s", Exchange: ExchangeRetry, RoutingKey: "retry.webhook.30s"},
		{Queue: "notify.retry.webhook.2m", Exchange: ExchangeRetry, RoutingKey: "retry.webhook.2m"},
		{Queue: "notify.retry.webhook.10m", Exchange: ExchangeRetry, RoutingKey: "retry.webhook.10m"},
		{Queue: "notify.dlq.email", Exchange: ExchangeDLX, RoutingKey: "email"},
		{Queue: "notify.dlq.webhook", Exchange: ExchangeDLX, RoutingKey: "webhook"},
	}
	if !reflect.DeepEqual(topology.Bindings, wantBindings) {
		t.Errorf("bindings = %#v, want %#v", topology.Bindings, wantBindings)
	}
}

func TestBuildTopologyDeliveryQueues(t *testing.T) {
	topology := mustBuildTopology(t)

	for _, channel := range []notification.Channel{notification.ChannelEmail, notification.ChannelWebhook} {
		name := DeliveryQueue(channel)
		if want := "notify.delivery." + string(channel); name != want {
			t.Errorf("DeliveryQueue(%q) = %q, want %q", channel, name, want)
		}

		queue := findQueue(t, topology, name)
		wantArgs := amqp091.Table{
			"x-queue-type":              "quorum",
			"x-dead-letter-exchange":    ExchangeDLX,
			"x-dead-letter-routing-key": string(channel),
			"x-delivery-limit":          int32(DeliveryLimit),
			"x-max-length":              int32(DeliveryQueueMaxLength),
			"x-overflow":                "reject-publish",
		}
		if !reflect.DeepEqual(queue.Args, wantArgs) {
			t.Errorf("queue %q args = %#v, want %#v", name, queue.Args, wantArgs)
		}

		binding := findBinding(t, topology, name)
		wantBinding := Binding{Queue: name, Exchange: ExchangeDelivery, RoutingKey: string(channel)}
		if binding != wantBinding {
			t.Errorf("binding for %q = %#v, want %#v", name, binding, wantBinding)
		}
	}
}

func TestBuildTopologyRetryQueues(t *testing.T) {
	topology := mustBuildTopology(t)

	tests := []struct {
		delay time.Duration
		label string
		ttl   int64
	}{
		{delay: 5 * time.Second, label: "5s", ttl: 5000},
		{delay: 2 * time.Minute, label: "2m", ttl: 120000},
	}

	for _, test := range tests {
		name := "notify.retry.email." + test.label
		if got := RetryQueue(notification.ChannelEmail, test.delay); got != name {
			t.Errorf("RetryQueue(email, %s) = %q, want %q", test.delay, got, name)
		}
		wantKey := "retry.email." + test.label
		if got := RetryRoutingKey(notification.ChannelEmail, test.delay); got != wantKey {
			t.Errorf("RetryRoutingKey(email, %s) = %q, want %q", test.delay, got, wantKey)
		}

		queue := findQueue(t, topology, name)
		wantArgs := amqp091.Table{
			"x-queue-type":              "quorum",
			"x-message-ttl":             test.ttl,
			"x-dead-letter-exchange":    ExchangeDelivery,
			"x-dead-letter-routing-key": "email",
		}
		if !reflect.DeepEqual(queue.Args, wantArgs) {
			t.Errorf("queue %q args = %#v, want %#v", name, queue.Args, wantArgs)
		}

		binding := findBinding(t, topology, name)
		wantBinding := Binding{Queue: name, Exchange: ExchangeRetry, RoutingKey: wantKey}
		if binding != wantBinding {
			t.Errorf("binding for %q = %#v, want %#v", name, binding, wantBinding)
		}
	}

	retryQueues := 0
	for _, queue := range topology.Queues {
		if strings.HasPrefix(queue.Name, "notify.retry.") {
			retryQueues++
		}
	}
	if retryQueues != 8 {
		t.Errorf("retry queues = %d, want 8", retryQueues)
	}
}

func TestBuildTopologyDLQ(t *testing.T) {
	topology := mustBuildTopology(t)

	wantArgs := amqp091.Table{
		"x-queue-type": "quorum",
		"x-max-length": int32(DLQMaxLength),
		"x-overflow":   "reject-publish",
	}

	for _, channel := range []notification.Channel{notification.ChannelEmail, notification.ChannelWebhook} {
		name := DLQ(channel)
		if want := "notify.dlq." + string(channel); name != want {
			t.Errorf("DLQ(%q) = %q, want %q", channel, name, want)
		}

		queue := findQueue(t, topology, name)
		if !reflect.DeepEqual(queue.Args, wantArgs) {
			t.Errorf("queue %q args = %#v, want %#v", name, queue.Args, wantArgs)
		}

		binding := findBinding(t, topology, name)
		wantBinding := Binding{Queue: name, Exchange: ExchangeDLX, RoutingKey: string(channel)}
		if binding != wantBinding {
			t.Errorf("binding for %q = %#v, want %#v", name, binding, wantBinding)
		}
	}
}

func TestBuildTopologyRejectsInvalidDelays(t *testing.T) {
	tests := []struct {
		name   string
		delays []time.Duration
	}{
		{name: "empty", delays: nil},
		{name: "zero", delays: []time.Duration{0}},
		{name: "negative", delays: []time.Duration{-time.Second}},
		{name: "below one millisecond", delays: []time.Duration{time.Millisecond - time.Nanosecond}},
		{name: "equal", delays: []time.Duration{time.Second, time.Second}},
		{name: "decreasing", delays: []time.Duration{2 * time.Second, time.Second}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := BuildTopology(test.delays); err == nil {
				t.Fatalf("BuildTopology(%v) error = nil, want error", test.delays)
			}
		})
	}
}

func TestDelayLabel(t *testing.T) {
	tests := []struct {
		delay time.Duration
		want  string
	}{
		{delay: 5 * time.Second, want: "5s"},
		{delay: 30 * time.Second, want: "30s"},
		{delay: 2 * time.Minute, want: "2m"},
		{delay: 10 * time.Minute, want: "10m"},
		{delay: 200 * time.Millisecond, want: "200ms"},
		{delay: 90 * time.Second, want: "90s"},
		{delay: 1500 * time.Millisecond, want: "1500ms"},
		{delay: 2 * time.Hour, want: "2h"},
		{delay: 3 * time.Microsecond, want: "3us"},
		{delay: 1500*time.Microsecond + time.Nanosecond, want: "1_500001ms"},
	}

	for _, test := range tests {
		label := DelayLabel(test.delay)
		if label != test.want {
			t.Errorf("DelayLabel(%s) = %q, want %q", test.delay, label, test.want)
		}
		if strings.ContainsAny(label, ": ") {
			t.Errorf("DelayLabel(%s) = %q contains colon or space", test.delay, label)
		}
	}
}
