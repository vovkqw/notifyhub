//go:build integration

package broker_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	dto "github.com/prometheus/client_model/go"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/testcontainers/testcontainers-go"

	"github.com/vovkqw/notifyhub/internal/broker"
	"github.com/vovkqw/notifyhub/internal/notification"
	"github.com/vovkqw/notifyhub/internal/observability"
)

func TestBrokerIntegration(t *testing.T) {
	testcontainers.SkipIfProviderIsNotHealthy(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	container := startRabbitMQ(ctx, t)

	amqpURL, err := container.AmqpURL(ctx)
	if err != nil {
		t.Fatalf("get amqp url: %v", err)
	}
	managementURL, err := container.HttpURL(ctx)
	if err != nil {
		t.Fatalf("get management url: %v", err)
	}

	metrics := observability.NewMetrics()

	conn, err := broker.Dial(amqpURL)
	if err != nil {
		t.Fatalf("dial broker: %v", err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close broker connection: %v", err)
		}
	})

	topology, err := broker.BuildTopology([]time.Duration{testRetryDelay})
	if err != nil {
		t.Fatalf("build topology: %v", err)
	}
	setupChannel := brokerChannel(t, conn)
	if err := topology.Declare(setupChannel); err != nil {
		t.Fatalf("declare topology: %v", err)
	}
	if err := setupChannel.Close(); err != nil {
		t.Fatalf("close setup channel: %v", err)
	}

	httpClient := &http.Client{Timeout: 5 * time.Second}
	waitForManagement(ctx, t, httpClient, managementURL, 10*time.Second)

	t.Run("connection lifecycle", func(t *testing.T) {
		other, err := broker.Dial(amqpURL)
		if err != nil {
			t.Fatalf("dial second connection: %v", err)
		}
		closeCh := other.NotifyClose(make(chan *amqp.Error, 1))

		if other.IsClosed() {
			t.Fatal("new connection is closed")
		}

		started := time.Now()
		if err := other.Close(); err != nil {
			t.Fatalf("close connection: %v", err)
		}
		if elapsed := time.Since(started); elapsed > broker.CloseTimeout {
			t.Errorf("close took %s, want at most %s", elapsed, broker.CloseTimeout)
		}
		if !other.IsClosed() {
			t.Error("connection is open after Close")
		}
		if err := other.Close(); err != nil {
			t.Errorf("second Close() error = %v, want nil", err)
		}

		select {
		case closeErr := <-closeCh:
			_ = closeErr
		case <-time.After(2 * time.Second):
			t.Error("NotifyClose did not fire")
		}
	})

	t.Run("publisher confirm and persistence", func(t *testing.T) {
		publisher, err := broker.NewPublisherWithMetrics(conn, metrics)
		if err != nil {
			t.Fatalf("NewPublisher() error = %v", err)
		}
		defer func() {
			if err := publisher.Close(); err != nil {
				t.Errorf("close publisher: %v", err)
			}
		}()

		message := broker.Message{
			Version:        broker.MessageVersion,
			MessageID:      uuid.New(),
			NotificationID: uuid.New(),
			Channel:        notification.ChannelEmail,
			Attempt:        1,
		}
		if err := publisher.PublishMessage(
			ctx,
			broker.ExchangeDelivery,
			string(notification.ChannelEmail),
			message,
			testTraceparent,
			"",
		); err != nil {
			t.Fatalf("PublishMessage() error = %v", err)
		}

		raw := brokerChannel(t, conn)
		delivery := mustPollQueueMessage(
			ctx,
			t,
			raw,
			broker.DeliveryQueue(notification.ChannelEmail),
			5*time.Second,
		)

		wantBody, err := json.Marshal(message)
		if err != nil {
			t.Fatalf("marshal message: %v", err)
		}
		if !bytes.Equal(delivery.Body, wantBody) {
			t.Errorf("body = %s, want %s", delivery.Body, wantBody)
		}
		if delivery.DeliveryMode != amqp.Persistent {
			t.Errorf("delivery mode = %d, want %d", delivery.DeliveryMode, amqp.Persistent)
		}
		if delivery.MessageId != message.MessageID.String() {
			t.Errorf("MessageId = %q, want %q", delivery.MessageId, message.MessageID)
		}
		if got := delivery.Headers[broker.HeaderMessageID]; got != message.MessageID.String() {
			t.Errorf("header %s = %v, want %s", broker.HeaderMessageID, got, message.MessageID)
		}
		if got := delivery.Headers[broker.HeaderNotificationID]; got != message.NotificationID.String() {
			t.Errorf("header %s = %v, want %s", broker.HeaderNotificationID, got, message.NotificationID)
		}
		if got := delivery.Headers[broker.HeaderAttempt]; got != int32(1) {
			t.Errorf("header %s = %v, want 1", broker.HeaderAttempt, got)
		}
		if err := delivery.Ack(false); err != nil {
			t.Fatalf("ack delivery: %v", err)
		}

		if err := publisher.Close(); err != nil {
			t.Fatalf("Close() error = %v", err)
		}
		err = publisher.Publish(ctx, broker.ExchangeDelivery, "email", amqp.Publishing{
			MessageId: uuid.NewString(),
			Body:      []byte(`{}`),
		})
		if !errors.Is(err, broker.ErrBrokerUnavailable) {
			t.Errorf("Publish() after Close error = %v, want ErrBrokerUnavailable", err)
		}
	})

	t.Run("publisher unroutable", func(t *testing.T) {
		publisher, err := broker.NewPublisherWithMetrics(conn, metrics)
		if err != nil {
			t.Fatalf("NewPublisher() error = %v", err)
		}
		defer func() {
			if err := publisher.Close(); err != nil {
				t.Errorf("close publisher: %v", err)
			}
		}()

		messageID := uuid.NewString()
		err = publisher.Publish(ctx, broker.ExchangeDelivery, "unroutable-"+uuid.NewString(), amqp.Publishing{
			MessageId: messageID,
			Body:      []byte(`{}`),
		})
		if !errors.Is(err, broker.ErrUnroutable) {
			t.Fatalf("Publish() error = %v, want ErrUnroutable", err)
		}

		var unroutable *broker.UnroutableError
		if !errors.As(err, &unroutable) {
			t.Fatalf("error = %T %v, want *broker.UnroutableError", err, err)
		}
		if unroutable.MessageID != messageID {
			t.Errorf("unroutable message ID = %q, want %q", unroutable.MessageID, messageID)
		}
		if unroutable.Exchange != broker.ExchangeDelivery {
			t.Errorf("unroutable exchange = %q, want %q", unroutable.Exchange, broker.ExchangeDelivery)
		}
		if unroutable.ReplyCode != 312 {
			t.Errorf("unroutable reply code = %d, want 312", unroutable.ReplyCode)
		}
	})

	t.Run("publisher receives broker nack", func(t *testing.T) {
		raw := brokerChannel(t, conn)
		queue := "test.nack." + uuid.NewString()
		routingKey := "nack-" + uuid.NewString()

		if _, err := raw.QueueDeclare(queue, true, false, false, false, amqp.Table{
			"x-queue-type": "quorum",
			"x-max-length": int32(1),
			"x-overflow":   "reject-publish",
		}); err != nil {
			t.Fatalf("declare nack queue: %v", err)
		}
		t.Cleanup(func() {
			if _, err := raw.QueueDelete(queue, false, false, false); err != nil {
				t.Errorf("delete nack queue: %v", err)
			}
		})
		if err := raw.QueueBind(queue, routingKey, broker.ExchangeDelivery, false, nil); err != nil {
			t.Fatalf("bind nack queue: %v", err)
		}

		publisher, err := broker.NewPublisherWithMetrics(conn, metrics)
		if err != nil {
			t.Fatalf("NewPublisher() error = %v", err)
		}
		defer func() {
			if err := publisher.Close(); err != nil {
				t.Errorf("close publisher: %v", err)
			}
		}()

		var nacked bool
		for attempt := 1; attempt <= 6; attempt++ {
			err = publisher.Publish(ctx, broker.ExchangeDelivery, routingKey, amqp.Publishing{
				MessageId: uuid.NewString(),
				Body:      []byte(`{}`),
			})
			if err != nil {
				if errors.Is(err, broker.ErrNotConfirmed) {
					nacked = true
					break
				}
				t.Fatalf("Publish() error = %v, want ErrNotConfirmed", err)
			}
			time.Sleep(20 * time.Millisecond)
		}
		if !nacked {
			t.Fatal("broker did not nack any publish within 6 attempts")
		}
	})

	t.Run("consumer prefetch and manual ack", func(t *testing.T) {
		const total = 20

		raw := brokerConfirmChannel(t, conn)
		if _, err := raw.QueuePurge(broker.DeliveryQueue(notification.ChannelEmail), false); err != nil {
			t.Fatalf("purge delivery queue: %v", err)
		}

		for i := 0; i < total; i++ {
			message := newMessage(notification.ChannelEmail, 1)
			body := []byte(fmt.Sprintf("broker-body-secret-%d", i))
			publishWithConfirmation(
				ctx,
				t,
				raw,
				broker.ExchangeDelivery,
				string(notification.ChannelEmail),
				body,
				message.Headers(testTraceparent, ""),
			)
		}

		var logs bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&logs, nil))
		release := make(chan struct{})
		started := make(chan struct{})
		var startedOnce sync.Once
		var releaseOnce sync.Once
		var handled atomic.Int32

		handler := func(context.Context, amqp.Delivery) broker.Outcome {
			handled.Add(1)
			startedOnce.Do(func() { close(started) })
			<-release
			return broker.Ack
		}

		consumer, err := broker.NewConsumer(
			conn,
			broker.DeliveryQueue(notification.ChannelEmail),
			5,
			handler,
			logger,
			broker.WithConsumerMetrics(metrics),
		)
		if err != nil {
			t.Fatalf("NewConsumer() error = %v", err)
		}
		defer func() {
			releaseOnce.Do(func() { close(release) })
			_ = consumer.Close()
			if _, err := raw.QueuePurge(broker.DeliveryQueue(notification.ChannelEmail), false); err != nil {
				t.Errorf("purge delivery queue after test: %v", err)
			}
		}()

		runErr := make(chan error, 1)
		go func() {
			runErr <- consumer.Run(ctx)
		}()

		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("handler did not start")
		}

		// Брокер выдал prefetch-окно из 5 сообщений, поэтому ready = total - 5.
		ready := waitQueueReady(ctx, t, raw, broker.DeliveryQueue(notification.ChannelEmail), total-5, 3*time.Second)
		if ready != total-5 {
			t.Errorf("ready = %d, want %d for prefetch 5", ready, total-5)
		}

		releaseOnce.Do(func() { close(release) })
		waitForHandled(t, &handled, total, 5*time.Second)

		if err := consumer.Close(); err != nil {
			t.Fatalf("Close() error = %v", err)
		}
		select {
		case err := <-runErr:
			if !errors.Is(err, broker.ErrConsumerClosed) {
				t.Errorf("Run() error = %v, want ErrConsumerClosed", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("consumer Run did not return")
		}

		logged := logs.String()
		if !strings.Contains(logged, `"message_id"`) {
			t.Errorf("logs do not contain message_id: %s", logged)
		}
		if strings.Contains(logged, "broker-body-secret-") {
			t.Errorf("logs contain message body: %s", logged)
		}
	})

	t.Run("consumer nack drop to dlq", func(t *testing.T) {
		raw := brokerConfirmChannel(t, conn)
		message := newMessage(notification.ChannelEmail, 1)
		body := []byte("broker-poison-" + uuid.NewString())
		publishWithConfirmation(
			ctx,
			t,
			raw,
			broker.ExchangeDelivery,
			string(notification.ChannelEmail),
			body,
			message.Headers("", "poison"),
		)

		handler := func(context.Context, amqp.Delivery) broker.Outcome {
			return broker.NackDrop
		}
		consumer, err := broker.NewConsumer(
			conn,
			broker.DeliveryQueue(notification.ChannelEmail),
			1,
			handler,
			nil,
			broker.WithConsumerMetrics(metrics),
		)
		if err != nil {
			t.Fatalf("NewConsumer() error = %v", err)
		}

		runErr := make(chan error, 1)
		go func() {
			runErr <- consumer.Run(ctx)
		}()

		dead := mustPollQueueMessage(ctx, t, raw, broker.DLQ(notification.ChannelEmail), 5*time.Second)
		if !bytes.Equal(dead.Body, body) {
			t.Errorf("dlq body = %s, want %s", dead.Body, body)
		}
		if err := dead.Ack(false); err != nil {
			t.Fatalf("ack dlq delivery: %v", err)
		}

		if err := consumer.Close(); err != nil {
			t.Fatalf("Close() error = %v", err)
		}
		if err := <-runErr; !errors.Is(err, broker.ErrConsumerClosed) {
			t.Errorf("Run() error = %v, want ErrConsumerClosed", err)
		}
	})

	t.Run("consumer queue cancel", func(t *testing.T) {
		raw := brokerChannel(t, conn)
		queue := "test.cancel." + uuid.NewString()
		if _, err := raw.QueueDeclare(queue, true, false, false, false, amqp.Table{
			"x-queue-type": "quorum",
		}); err != nil {
			t.Fatalf("declare cancel queue: %v", err)
		}

		handler := func(context.Context, amqp.Delivery) broker.Outcome {
			return broker.Ack
		}
		consumer, err := broker.NewConsumer(conn, queue, 1, handler, nil, broker.WithConsumerMetrics(metrics))
		if err != nil {
			t.Fatalf("NewConsumer() error = %v", err)
		}

		runErr := make(chan error, 1)
		go func() {
			runErr <- consumer.Run(ctx)
		}()

		if _, err := raw.QueueDelete(queue, false, false, false); err != nil {
			t.Fatalf("delete cancel queue: %v", err)
		}

		select {
		case err := <-runErr:
			if !errors.Is(err, broker.ErrConsumerCanceled) {
				t.Errorf("Run() error = %v, want ErrConsumerCanceled", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("consumer did not stop after queue cancel")
		}
		if err := consumer.Close(); err != nil {
			t.Errorf("Close() error = %v, want nil", err)
		}
	})

	t.Run("consumer connection close", func(t *testing.T) {
		other, err := broker.Dial(amqpURL)
		if err != nil {
			t.Fatalf("dial consumer connection: %v", err)
		}
		raw := brokerChannel(t, other)
		queue := "test.connclose." + uuid.NewString()
		if _, err := raw.QueueDeclare(queue, true, false, false, false, amqp.Table{
			"x-queue-type": "quorum",
		}); err != nil {
			t.Fatalf("declare connection-close queue: %v", err)
		}

		handler := func(context.Context, amqp.Delivery) broker.Outcome {
			return broker.Ack
		}
		consumer, err := broker.NewConsumer(other, queue, 1, handler, nil, broker.WithConsumerMetrics(metrics))
		if err != nil {
			t.Fatalf("NewConsumer() error = %v", err)
		}

		runErr := make(chan error, 1)
		go func() {
			runErr <- consumer.Run(ctx)
		}()

		if err := other.Close(); err != nil {
			t.Fatalf("close consumer connection: %v", err)
		}

		select {
		case err := <-runErr:
			if !errors.Is(err, broker.ErrBrokerUnavailable) {
				t.Errorf("Run() error = %v, want ErrBrokerUnavailable", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("consumer did not stop after connection close")
		}
		if err := consumer.Close(); err != nil {
			t.Errorf("Close() error = %v, want nil", err)
		}
	})

	t.Run("consumer graceful close", func(t *testing.T) {
		raw := brokerConfirmChannel(t, conn)
		queue := "test.graceful." + uuid.NewString()
		if _, err := raw.QueueDeclare(queue, true, false, false, false, amqp.Table{
			"x-queue-type": "quorum",
		}); err != nil {
			t.Fatalf("declare graceful queue: %v", err)
		}
		t.Cleanup(func() {
			if _, err := raw.QueueDelete(queue, false, false, false); err != nil {
				t.Errorf("delete graceful queue: %v", err)
			}
		})

		message := newMessage(notification.ChannelEmail, 1)
		publishWithConfirmation(ctx, t, raw, "", queue, []byte(`{"test":"graceful"}`), message.Headers("", ""))

		release := make(chan struct{})
		started := make(chan struct{})
		var startedOnce sync.Once
		handler := func(context.Context, amqp.Delivery) broker.Outcome {
			startedOnce.Do(func() { close(started) })
			<-release
			return broker.Ack
		}
		consumer, err := broker.NewConsumer(conn, queue, 1, handler, nil, broker.WithConsumerMetrics(metrics))
		if err != nil {
			t.Fatalf("NewConsumer() error = %v", err)
		}

		runErr := make(chan error, 1)
		go func() {
			runErr <- consumer.Run(ctx)
		}()

		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("handler did not start")
		}

		closeErr := make(chan error, 1)
		go func() {
			closeErr <- consumer.Close()
		}()

		select {
		case err := <-closeErr:
			t.Fatalf("Close() returned before handler finished: %v", err)
		case <-time.After(100 * time.Millisecond):
		}

		close(release)

		select {
		case err := <-closeErr:
			if err != nil {
				t.Errorf("Close() error = %v, want nil", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Close() did not return after handler finished")
		}

		select {
		case err := <-runErr:
			if !errors.Is(err, broker.ErrConsumerClosed) {
				t.Errorf("Run() error = %v, want ErrConsumerClosed", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Run() did not return after Close")
		}
	})

	t.Run("broker metrics", func(t *testing.T) {
		families, err := metrics.Registry().Gather()
		if err != nil {
			t.Fatalf("gather metrics: %v", err)
		}

		for _, result := range []string{"success", "unroutable", "nack"} {
			if got := metricCounterValue(t, families, "notifyhub_broker_publish_total", "result", result); got <= 0 {
				t.Errorf("notifyhub_broker_publish_total{result=%q} = %v, want > 0", result, got)
			}
		}
		for _, result := range []string{"ack", "nack"} {
			if got := metricCounterValue(t, families, "notifyhub_broker_consume_total", "result", result); got <= 0 {
				t.Errorf("notifyhub_broker_consume_total{result=%q} = %v, want > 0", result, got)
			}
		}
		if findMetricFamily(families, "notifyhub_broker_reconnects_total") == nil {
			t.Error("notifyhub_broker_reconnects_total metric is missing")
		}
	})
}

func brokerChannel(t *testing.T, conn *broker.Connection) *amqp.Channel {
	t.Helper()

	channel, err := conn.Channel()
	if err != nil {
		t.Fatalf("open broker channel: %v", err)
	}
	t.Cleanup(func() {
		if err := channel.Close(); err != nil && !errors.Is(err, amqp.ErrClosed) {
			t.Errorf("close broker channel: %v", err)
		}
	})

	return channel
}

func brokerConfirmChannel(t *testing.T, conn *broker.Connection) *amqp.Channel {
	t.Helper()

	channel := brokerChannel(t, conn)
	if err := channel.Confirm(false); err != nil {
		t.Fatalf("enable publisher confirms: %v", err)
	}
	return channel
}

func waitQueueReady(
	ctx context.Context,
	t *testing.T,
	channel *amqp.Channel,
	queue string,
	want int,
	timeout time.Duration,
) int {
	t.Helper()

	deadline := time.Now().Add(timeout)
	var last int
	for {
		info, err := channel.QueueDeclarePassive(queue, true, false, false, false, nil)
		if err != nil {
			t.Fatalf("inspect queue %q: %v", queue, err)
		}
		last = info.Messages
		if last == want {
			return last
		}
		if !time.Now().Before(deadline) {
			return last
		}
		select {
		case <-ctx.Done():
			return last
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func waitForHandled(t *testing.T, handled *atomic.Int32, want int32, timeout time.Duration) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for {
		got := handled.Load()
		if got >= want {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("handled = %d, want %d", got, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func findMetricFamily(families []*dto.MetricFamily, name string) *dto.MetricFamily {
	for _, family := range families {
		if family.GetName() == name {
			return family
		}
	}
	return nil
}

func metricCounterValue(
	t *testing.T,
	families []*dto.MetricFamily,
	name, label, value string,
) float64 {
	t.Helper()

	family := findMetricFamily(families, name)
	if family == nil {
		t.Fatalf("metric family %q is missing", name)
	}
	for _, metric := range family.GetMetric() {
		for _, pair := range metric.GetLabel() {
			if pair.GetName() == label && pair.GetValue() == value {
				return metric.GetCounter().GetValue()
			}
		}
	}
	t.Fatalf("metric %s{%s=%q} is missing", name, label, value)
	return 0
}
