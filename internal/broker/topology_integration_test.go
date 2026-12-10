//go:build integration

package broker_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/rabbitmq"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/vovkqw/notifyhub/internal/broker"
	"github.com/vovkqw/notifyhub/internal/notification"
)

const (
	testRabbitMQImage      = "rabbitmq:4.1-management"
	testManagementUser     = "guest"
	testManagementPassword = "guest"
	testRetryDelay         = 300 * time.Millisecond
	testTraceparent        = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
)

// queueDetails - ответ management API с описанием очереди.
type queueDetails struct {
	Name      string         `json:"name"`
	Type      string         `json:"type"`
	Durable   bool           `json:"durable"`
	Arguments map[string]any `json:"arguments"`
}

// queueBinding - привязка очереди из ответа management API.
type queueBinding struct {
	Source      string `json:"source"`
	Destination string `json:"destination"`
	RoutingKey  string `json:"routing_key"`
}

// exchangeDetails - ответ management API с описанием exchange.
type exchangeDetails struct {
	Name    string `json:"name"`
	Type    string `json:"type"`
	Durable bool   `json:"durable"`
}

func TestTopologyIntegration(t *testing.T) {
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

	conn, err := amqp.Dial(amqpURL)
	if err != nil {
		t.Fatalf("dial rabbitmq: %v", err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Logf("close amqp connection: %v", err)
		}
	})

	topology, err := broker.BuildTopology([]time.Duration{testRetryDelay})
	if err != nil {
		t.Fatalf("build topology: %v", err)
	}

	// Объявляем топологию один раз для всех подтестов.
	setupChannel := openChannel(t, conn)
	if err := topology.Declare(setupChannel); err != nil {
		t.Fatalf("declare topology: %v", err)
	}
	if err := setupChannel.Close(); err != nil {
		t.Fatalf("close setup channel: %v", err)
	}

	httpClient := &http.Client{Timeout: 5 * time.Second}
	waitForManagement(ctx, t, httpClient, managementURL, 10*time.Second)

	t.Run("idempotent declaration and topology metadata", func(t *testing.T) {
		ch := openChannel(t, conn)
		defer func() {
			if err := ch.Close(); err != nil {
				t.Logf("close channel: %v", err)
			}
		}()

		if err := topology.Declare(ch); err != nil {
			t.Fatalf("first topology declaration: %v", err)
		}
		if err := broker.DeclareTopology(ch, topology); err != nil {
			t.Fatalf("second topology declaration: %v", err)
		}

		bindings := fetchBindings(ctx, t, httpClient, managementURL)

		deliveryCases := []struct {
			channel    notification.Channel
			routingKey string
		}{
			{channel: notification.ChannelEmail, routingKey: "email"},
			{channel: notification.ChannelWebhook, routingKey: "webhook"},
		}
		for _, testCase := range deliveryCases {
			name := broker.DeliveryQueue(testCase.channel)
			queue := fetchQueue(ctx, t, httpClient, managementURL, name)
			if queue.Name != name {
				t.Errorf("queue name = %q, want %q", queue.Name, name)
			}
			assertQuorumQueue(t, queue)
			requireStringArg(t, queue, "x-dead-letter-exchange", broker.ExchangeDLX)
			requireStringArg(t, queue, "x-dead-letter-routing-key", testCase.routingKey)
			requireNumberArg(t, queue, "x-delivery-limit", broker.DeliveryLimit)
			requireNumberArg(t, queue, "x-max-length", broker.DeliveryQueueMaxLength)
			requireStringArg(t, queue, "x-overflow", "reject-publish")
			assertBinding(t, name, bindings, broker.ExchangeDelivery, testCase.routingKey)
		}

		retryName := broker.RetryQueue(notification.ChannelEmail, testRetryDelay)
		retryQueue := fetchQueue(ctx, t, httpClient, managementURL, retryName)
		if retryQueue.Name != "notify.retry.email.300ms" {
			t.Errorf("retry queue name = %q, want notify.retry.email.300ms", retryQueue.Name)
		}
		assertQuorumQueue(t, retryQueue)
		requireNumberArg(t, retryQueue, "x-message-ttl", 300)
		requireStringArg(t, retryQueue, "x-dead-letter-exchange", broker.ExchangeDelivery)
		requireStringArg(t, retryQueue, "x-dead-letter-routing-key", "email")
		assertBinding(t, retryName, bindings, broker.ExchangeRetry, broker.RetryRoutingKey(notification.ChannelEmail, testRetryDelay))

		dlqName := broker.DLQ(notification.ChannelEmail)
		dlq := fetchQueue(ctx, t, httpClient, managementURL, dlqName)
		if dlq.Name != dlqName {
			t.Errorf("dlq name = %q, want %q", dlq.Name, dlqName)
		}
		assertQuorumQueue(t, dlq)
		requireNumberArg(t, dlq, "x-max-length", broker.DLQMaxLength)
		requireStringArg(t, dlq, "x-overflow", "reject-publish")
		assertBinding(t, dlqName, bindings, broker.ExchangeDLX, "email")

		for _, name := range []string{broker.ExchangeDelivery, broker.ExchangeRetry, broker.ExchangeDLX} {
			var exchange exchangeDetails
			getJSON(ctx, t, httpClient, managementURL, "/api/exchanges/%2F/"+name, &exchange)
			if exchange.Name != name {
				t.Errorf("exchange name = %q, want %q", exchange.Name, name)
			}
			if exchange.Type != "direct" {
				t.Errorf("exchange %q type = %q, want direct", name, exchange.Type)
			}
			if !exchange.Durable {
				t.Errorf("exchange %q is not durable", name)
			}
		}
	})

	t.Run("retry queue returns message after ttl", func(t *testing.T) {
		ch := openChannel(t, conn)
		defer func() {
			if err := ch.Close(); err != nil {
				t.Logf("close channel: %v", err)
			}
		}()

		if err := ch.Confirm(false); err != nil {
			t.Fatalf("enable publisher confirms: %v", err)
		}

		message := newMessage(notification.ChannelEmail, 1)
		body, err := json.Marshal(message)
		if err != nil {
			t.Fatalf("marshal message: %v", err)
		}
		headers := message.Headers(testTraceparent, "")

		publishWithConfirmation(ctx, t, ch, broker.ExchangeDelivery, "email", body, headers)

		delivery := mustPollQueueMessage(ctx, t, ch, broker.DeliveryQueue(notification.ChannelEmail), 5*time.Second)
		if !bytes.Equal(delivery.Body, body) {
			t.Errorf("delivery body = %s, want %s", delivery.Body, body)
		}
		if err := delivery.Ack(false); err != nil {
			t.Fatalf("ack delivery: %v", err)
		}

		publishedAt := time.Now()
		publishWithConfirmation(ctx, t, ch, broker.ExchangeRetry, broker.RetryRoutingKey(notification.ChannelEmail, testRetryDelay), body, headers)

		delivery = mustPollQueueMessage(ctx, t, ch, broker.DeliveryQueue(notification.ChannelEmail), 5*time.Second)
		elapsed := time.Since(publishedAt)
		if elapsed < 200*time.Millisecond {
			t.Errorf("retry delay = %s, want at least 200ms", elapsed)
		}
		if elapsed > 5*time.Second {
			t.Errorf("retry delay = %s, want at most 5s", elapsed)
		}
		if !bytes.Equal(delivery.Body, body) {
			t.Errorf("retry body = %s, want %s", delivery.Body, body)
		}
		if err := delivery.Ack(false); err != nil {
			t.Fatalf("ack retry delivery: %v", err)
		}
		t.Logf("сообщение вернулось из retry-очереди через %s", elapsed)
	})

	t.Run("delivery limit moves poison message to dlq", func(t *testing.T) {
		ch := openChannel(t, conn)
		defer func() {
			if err := ch.Close(); err != nil {
				t.Logf("close channel: %v", err)
			}
		}()

		if err := ch.Confirm(false); err != nil {
			t.Fatalf("enable publisher confirms: %v", err)
		}

		poisonMessage := newMessage(notification.ChannelEmail, 1)
		poisonBody, err := json.Marshal(poisonMessage)
		if err != nil {
			t.Fatalf("marshal poison message: %v", err)
		}
		headers := poisonMessage.Headers("", "poison delivery for integration test")

		publishWithConfirmation(ctx, t, ch, broker.ExchangeDelivery, "email", poisonBody, headers)

		deliveryQueue := broker.DeliveryQueue(notification.ChannelEmail)
		deliveries := 0
		for deliveries < broker.DeliveryLimit+5 {
			delivery, ok, err := pollQueueMessage(ctx, ch, deliveryQueue, 2*time.Second)
			if err != nil {
				t.Fatalf("get poison delivery: %v", err)
			}
			if !ok {
				break
			}
			deliveries++
			if !bytes.Equal(delivery.Body, poisonBody) {
				t.Errorf("unexpected delivery body = %s, want %s", delivery.Body, poisonBody)
			}
			if err := delivery.Nack(false, true); err != nil {
				t.Fatalf("nack poison delivery: %v", err)
			}
			time.Sleep(20 * time.Millisecond)
		}
		if deliveries == 0 {
			t.Fatalf("poison message was not delivered")
		}
		t.Logf("ядовитое сообщение доставлено %d раз", deliveries)

		dlq := broker.DLQ(notification.ChannelEmail)
		deadline := time.Now().Add(5 * time.Second)
		var poisonDelivery *amqp.Delivery
		for poisonDelivery == nil {
			delivery, ok, err := pollQueueMessage(ctx, ch, dlq, time.Until(deadline))
			if err != nil {
				t.Fatalf("get dlq message: %v", err)
			}
			if !ok {
				break
			}
			if bytes.Equal(delivery.Body, poisonBody) {
				poisonDelivery = &delivery
				break
			}
			if err := delivery.Ack(false); err != nil {
				t.Fatalf("ack unexpected dlq message: %v", err)
			}
		}
		if poisonDelivery == nil {
			t.Fatalf("poison message not found in dlq after %d deliveries", deliveries)
		}
		if err := poisonDelivery.Ack(false); err != nil {
			t.Fatalf("ack poison dlq delivery: %v", err)
		}
	})

	t.Run("mismatched queue arguments fail", func(t *testing.T) {
		// Имена retry-очередей содержат метку задержки, поэтому изменение RETRY_DELAYS
		// добавляет новые очереди, а не меняет аргументы уже существующих.
		queueName := broker.DeliveryQueue(notification.ChannelEmail)
		var deliveryQueue broker.Queue
		for _, queue := range topology.Queues {
			if queue.Name == queueName {
				deliveryQueue = queue
				break
			}
		}
		if deliveryQueue.Name == "" {
			t.Fatalf("queue %q not found in topology", queueName)
		}

		// Канал закроет сервер, поэтому после ошибки его нельзя использовать снова.
		ch := openChannel(t, conn)
		defer func() {
			if err := ch.Close(); err != nil {
				t.Logf("close channel: %v", err)
			}
		}()

		args := make(amqp.Table, len(deliveryQueue.Args))
		for key, value := range deliveryQueue.Args {
			args[key] = value
		}
		args["x-delivery-limit"] = int32(broker.DeliveryLimit - 1)

		_, err := ch.QueueDeclare(
			deliveryQueue.Name,
			deliveryQueue.Durable,
			deliveryQueue.AutoDelete,
			deliveryQueue.Exclusive,
			false,
			args,
		)
		if err == nil {
			t.Fatalf("queue declaration with mismatched arguments succeeded, want error")
		}

		var amqpErr *amqp.Error
		if !errors.As(err, &amqpErr) {
			t.Fatalf("queue declaration error = %T %v, want *amqp091.Error", err, err)
		}
		if amqpErr.Code != 406 {
			t.Errorf("amqp error code = %d, want 406", amqpErr.Code)
		}
		if !strings.Contains(amqpErr.Reason, "PRECONDITION_FAILED") {
			t.Errorf("amqp error reason = %q, want PRECONDITION_FAILED", amqpErr.Reason)
		}
		if !strings.Contains(amqpErr.Reason, "x-delivery-limit") {
			t.Errorf("amqp error reason = %q, want x-delivery-limit", amqpErr.Reason)
		}
		t.Logf("ошибка несовпадения аргументов: %v", amqpErr)

		// Проверяем тот же сценарий для retry-очереди с другим TTL.
		retryName := broker.RetryQueue(notification.ChannelEmail, testRetryDelay)
		var retryQueue broker.Queue
		for _, queue := range topology.Queues {
			if queue.Name == retryName {
				retryQueue = queue
				break
			}
		}
		if retryQueue.Name == "" {
			t.Fatalf("queue %q not found in topology", retryName)
		}

		retryCh := openChannel(t, conn)
		defer func() {
			if err := retryCh.Close(); err != nil {
				t.Logf("close retry channel: %v", err)
			}
		}()

		retryArgs := make(amqp.Table, len(retryQueue.Args))
		for key, value := range retryQueue.Args {
			retryArgs[key] = value
		}
		retryArgs["x-message-ttl"] = int64(testRetryDelay/time.Millisecond) + 1

		_, err = retryCh.QueueDeclare(
			retryQueue.Name,
			retryQueue.Durable,
			retryQueue.AutoDelete,
			retryQueue.Exclusive,
			false,
			retryArgs,
		)
		if err == nil {
			t.Fatalf("retry queue declaration with mismatched TTL succeeded, want error")
		}
		amqpErr = nil
		if !errors.As(err, &amqpErr) {
			t.Fatalf("retry queue declaration error = %T %v, want *amqp091.Error", err, err)
		}
		if amqpErr.Code != 406 || !strings.Contains(amqpErr.Reason, "PRECONDITION_FAILED") {
			t.Errorf("retry queue declaration error = %v, want PRECONDITION_FAILED", amqpErr)
		}
		if !strings.Contains(amqpErr.Reason, "x-message-ttl") {
			t.Errorf("amqp error reason = %q, want x-message-ttl", amqpErr.Reason)
		}
		t.Logf("ошибка несовпадения TTL: %v", amqpErr)
	})
}

func startRabbitMQ(ctx context.Context, t *testing.T) *rabbitmq.RabbitMQContainer {
	t.Helper()

	container, err := rabbitmq.Run(
		ctx,
		testRabbitMQImage,
		testcontainers.WithAdditionalWaitStrategy(wait.ForListeningPort("5672/tcp").
			WithStartupTimeout(60*time.Second)),
	)
	if err != nil {
		t.Fatalf("run rabbitmq container: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := container.Terminate(stopCtx); err != nil {
			t.Errorf("terminate rabbitmq container: %v", err)
		}
	})

	return container
}

func openChannel(t *testing.T, conn *amqp.Connection) *amqp.Channel {
	t.Helper()

	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("open amqp channel: %v", err)
	}
	return ch
}

func newMessage(channel notification.Channel, attempt int) broker.Message {
	return broker.Message{
		Version:        broker.MessageVersion,
		MessageID:      uuid.New(),
		NotificationID: uuid.New(),
		Channel:        channel,
		Attempt:        attempt,
	}
}

func publishWithConfirmation(ctx context.Context, t *testing.T, ch *amqp.Channel, exchange, routingKey string, body []byte, headers amqp.Table) {
	t.Helper()

	confirmation, err := ch.PublishWithDeferredConfirmWithContext(ctx, exchange, routingKey, true, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Headers:      headers,
		Body:         body,
	})
	if err != nil {
		t.Fatalf("publish to exchange %q with key %q: %v", exchange, routingKey, err)
	}
	if confirmation == nil {
		t.Fatalf("publish to exchange %q with key %q: publisher confirms are not enabled", exchange, routingKey)
	}

	acked, err := confirmation.WaitContext(ctx)
	if err != nil {
		t.Fatalf("wait for publish confirmation to exchange %q with key %q: %v", exchange, routingKey, err)
	}
	if !acked {
		t.Fatalf("publish to exchange %q with key %q was not acked", exchange, routingKey)
	}
}

func pollQueueMessage(ctx context.Context, ch *amqp.Channel, queue string, timeout time.Duration) (amqp.Delivery, bool, error) {
	deadline := time.Now().Add(timeout)
	for {
		delivery, ok, err := ch.Get(queue, false)
		if err != nil {
			return amqp.Delivery{}, false, err
		}
		if ok {
			return delivery, true, nil
		}
		if !time.Now().Before(deadline) {
			return amqp.Delivery{}, false, nil
		}
		select {
		case <-ctx.Done():
			return amqp.Delivery{}, false, ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func mustPollQueueMessage(ctx context.Context, t *testing.T, ch *amqp.Channel, queue string, timeout time.Duration) amqp.Delivery {
	t.Helper()

	delivery, ok, err := pollQueueMessage(ctx, ch, queue, timeout)
	if err != nil {
		t.Fatalf("get message from queue %q: %v", queue, err)
	}
	if !ok {
		t.Fatalf("queue %q has no message after %s", queue, timeout)
	}
	return delivery
}

func waitForManagement(ctx context.Context, t *testing.T, client *http.Client, baseURL string, timeout time.Duration) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/api/overview", nil)
		if err != nil {
			t.Fatalf("create overview request: %v", err)
		}
		req.SetBasicAuth(testManagementUser, testManagementPassword)

		resp, err := client.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
			lastErr = fmt.Errorf("overview status %d", resp.StatusCode)
		} else {
			lastErr = err
		}

		if !time.Now().Before(deadline) {
			t.Fatalf("management api is not ready after %s: %v", timeout, lastErr)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func getJSON(ctx context.Context, t *testing.T, client *http.Client, baseURL, path string, target any) {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	var lastErr error
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+path, nil)
		if err != nil {
			t.Fatalf("create request for %q: %v", path, err)
		}
		req.SetBasicAuth(testManagementUser, testManagementPassword)

		resp, err := client.Do(req)
		if err == nil {
			body, readErr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if readErr == nil && resp.StatusCode == http.StatusOK {
				if err := json.Unmarshal(body, target); err != nil {
					t.Fatalf("decode response for %q: %v", path, err)
				}
				return
			}
			if readErr != nil {
				lastErr = readErr
			} else {
				lastErr = fmt.Errorf("status %d, body %s", resp.StatusCode, body)
			}
		} else {
			lastErr = err
		}

		if !time.Now().Before(deadline) {
			t.Fatalf("get %q: %v", path, lastErr)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func fetchQueue(ctx context.Context, t *testing.T, client *http.Client, baseURL, name string) queueDetails {
	t.Helper()

	var queue queueDetails
	getJSON(ctx, t, client, baseURL, "/api/queues/%2F/"+name, &queue)
	return queue
}

func assertQuorumQueue(t *testing.T, queue queueDetails) {
	t.Helper()

	if queue.Type != "quorum" {
		t.Errorf("queue %q type = %q, want quorum", queue.Name, queue.Type)
	}
	if !queue.Durable {
		t.Errorf("queue %q is not durable", queue.Name)
	}
	requireStringArg(t, queue, "x-queue-type", "quorum")
}

func fetchBindings(ctx context.Context, t *testing.T, client *http.Client, baseURL string) []queueBinding {
	t.Helper()

	var bindings []queueBinding
	getJSON(ctx, t, client, baseURL, "/api/bindings/%2F", &bindings)
	return bindings
}

func assertBinding(t *testing.T, queue string, bindings []queueBinding, source, routingKey string) {
	t.Helper()

	for _, binding := range bindings {
		if binding.Source == "" {
			continue
		}
		if binding.Source == source && binding.Destination == queue && binding.RoutingKey == routingKey {
			return
		}
	}
	t.Errorf("queue %q bindings = %#v, want source %q and routing key %q", queue, bindings, source, routingKey)
}

func requireStringArg(t *testing.T, queue queueDetails, key, want string) {
	t.Helper()

	raw, ok := queue.Arguments[key]
	if !ok {
		t.Fatalf("queue %q argument %q is missing", queue.Name, key)
	}
	value, ok := raw.(string)
	if !ok {
		t.Fatalf("queue %q argument %q = %T %v, want string", queue.Name, key, raw, raw)
	}
	if value != want {
		t.Errorf("queue %q argument %q = %q, want %q", queue.Name, key, value, want)
	}
}

func requireNumberArg(t *testing.T, queue queueDetails, key string, want float64) {
	t.Helper()

	raw, ok := queue.Arguments[key]
	if !ok {
		t.Fatalf("queue %q argument %q is missing", queue.Name, key)
	}
	value, ok := raw.(float64)
	if !ok {
		t.Fatalf("queue %q argument %q = %T %v, want float64", queue.Name, key, raw, raw)
	}
	if value != want {
		t.Errorf("queue %q argument %q = %v, want %v", queue.Name, key, value, want)
	}
}
