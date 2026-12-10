package worker

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/vovkqw/notifyhub/internal/broker"
	"github.com/vovkqw/notifyhub/internal/notification"
	"github.com/vovkqw/notifyhub/internal/observability"
	"github.com/vovkqw/notifyhub/internal/provider/email"
	"github.com/vovkqw/notifyhub/internal/provider/webhook"
	"github.com/vovkqw/notifyhub/internal/secretbox"
)

var (
	testNotificationID = uuid.MustParse("11111111-1111-4111-8111-111111111111")
	testMessageID      = uuid.MustParse("22222222-2222-4222-8222-222222222222")
	testEndpointID     = uuid.MustParse("33333333-3333-4333-8333-333333333333")
	testRetryDelays    = []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 300 * time.Millisecond, 400 * time.Millisecond}
)

type fakeRepository struct {
	notifications map[uuid.UUID]notification.Notification
	templates     map[string]notification.Template
	endpoints     map[uuid.UUID]notification.WebhookEndpoint

	lockAcquired bool
	lockErr      error
	getErr       error
	templateErr  error
	endpointErr  error
	saveErr      error

	lockCalls     int
	getCalls      int
	templateCalls int
	endpointCalls int
	saveResults   []AttemptResult
}

func newFakeRepository() *fakeRepository {
	return &fakeRepository{
		notifications: make(map[uuid.UUID]notification.Notification),
		templates:     make(map[string]notification.Template),
		endpoints:     make(map[uuid.UUID]notification.WebhookEndpoint),
		lockAcquired:  true,
	}
}

func (r *fakeRepository) WithNotificationLock(
	ctx context.Context,
	_ uuid.UUID,
	fn func(context.Context) error,
) (bool, error) {
	r.lockCalls++
	if r.lockErr != nil {
		return false, r.lockErr
	}
	if !r.lockAcquired {
		return false, nil
	}
	if err := fn(ctx); err != nil {
		return true, err
	}

	return true, nil
}

func (r *fakeRepository) GetNotification(
	_ context.Context,
	id uuid.UUID,
) (notification.Notification, error) {
	r.getCalls++
	if r.getErr != nil {
		return notification.Notification{}, r.getErr
	}

	value, ok := r.notifications[id]
	if !ok {
		return notification.Notification{}, notification.ErrNotFound
	}

	return value, nil
}

func (r *fakeRepository) GetTemplate(_ context.Context, slug string) (notification.Template, error) {
	r.templateCalls++
	if r.templateErr != nil {
		return notification.Template{}, r.templateErr
	}

	value, ok := r.templates[slug]
	if !ok {
		return notification.Template{}, notification.ErrNotFound
	}

	return value, nil
}

func (r *fakeRepository) GetWebhookEndpoint(
	_ context.Context,
	id uuid.UUID,
) (notification.WebhookEndpoint, error) {
	r.endpointCalls++
	if r.endpointErr != nil {
		return notification.WebhookEndpoint{}, r.endpointErr
	}

	value, ok := r.endpoints[id]
	if !ok {
		return notification.WebhookEndpoint{}, notification.ErrNotFound
	}

	return value, nil
}

func (r *fakeRepository) SaveResult(_ context.Context, result AttemptResult) error {
	r.saveResults = append(r.saveResults, result)
	return r.saveErr
}

type fakeEmailSender struct {
	calls       int
	messages    []email.EmailMessage
	result      email.Result
	err         error
	panicCalls  int
	hasDeadline bool
}

func (s *fakeEmailSender) Send(ctx context.Context, message email.EmailMessage) (email.Result, error) {
	s.calls++
	if s.calls <= s.panicCalls {
		panic("email sender panic")
	}
	if _, ok := ctx.Deadline(); ok {
		s.hasDeadline = true
	}
	s.messages = append(s.messages, message)

	return s.result, s.err
}

type fakeWebhookSender struct {
	calls       int
	messages    []webhook.WebhookMessage
	result      webhook.Result
	err         error
	hasDeadline bool
}

func (s *fakeWebhookSender) Send(
	ctx context.Context,
	message webhook.WebhookMessage,
) (webhook.Result, error) {
	s.calls++
	if _, ok := ctx.Deadline(); ok {
		s.hasDeadline = true
	}
	s.messages = append(s.messages, message)

	return s.result, s.err
}

type publishedMessage struct {
	exchange    string
	routingKey  string
	message     broker.Message
	traceparent string
	lastError   string
}

type fakePublisher struct {
	calls     int
	last      publishedMessage
	err       error
	onPublish func()
}

func (p *fakePublisher) PublishMessage(
	_ context.Context,
	exchange, routingKey string,
	message broker.Message,
	traceparent, lastError string,
) error {
	p.calls++
	p.last = publishedMessage{
		exchange:    exchange,
		routingKey:  routingKey,
		message:     message,
		traceparent: traceparent,
		lastError:   lastError,
	}
	if p.onPublish != nil {
		p.onPublish()
	}

	return p.err
}

func testSecretKey() []byte {
	return bytes.Repeat([]byte{0x42}, secretbox.KeySize)
}

func stringPtr(value string) *string {
	return &value
}

func metricCounterValue(
	t *testing.T,
	metrics *observability.Metrics,
	name string,
	labels map[string]string,
) float64 {
	t.Helper()

	families, err := metrics.Registry().Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}

	for _, family := range families {
		if family.GetName() != name {
			continue
		}

		var value float64
		for _, metric := range family.GetMetric() {
			matches := true
			for name, want := range labels {
				found := false
				for _, label := range metric.GetLabel() {
					if label.GetName() == name && label.GetValue() == want {
						found = true
						break
					}
				}
				if !found {
					matches = false
					break
				}
			}
			if matches {
				value += metric.GetCounter().GetValue()
			}
		}

		return value
	}

	return 0
}

func metricHistogramSampleCount(
	t *testing.T,
	metrics *observability.Metrics,
	name string,
	labels map[string]string,
) uint64 {
	t.Helper()

	families, err := metrics.Registry().Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}

	for _, family := range families {
		if family.GetName() != name {
			continue
		}

		var count uint64
		for _, metric := range family.GetMetric() {
			matches := true
			for labelName, want := range labels {
				found := false
				for _, label := range metric.GetLabel() {
					if label.GetName() == labelName && label.GetValue() == want {
						found = true
						break
					}
				}
				if !found {
					matches = false
					break
				}
			}
			if matches {
				count += metric.GetHistogram().GetSampleCount()
			}
		}

		return count
	}

	return 0
}

func emailNotification() notification.Notification {
	return notification.Notification{
		ID:           testNotificationID,
		Channel:      notification.ChannelEmail,
		Email:        stringPtr("user@example.com"),
		TemplateSlug: stringPtr("welcome"),
		Payload:      json.RawMessage(`{"name":"Ada"}`),
		Status:       notification.StatusPending,
	}
}

func testMessage(channel notification.Channel, attempt int) broker.Message {
	return broker.Message{
		Version:        broker.MessageVersion,
		MessageID:      testMessageID,
		NotificationID: testNotificationID,
		Channel:        channel,
		Attempt:        attempt,
	}
}

func testDelivery(t *testing.T, message broker.Message, traceparent string) amqp091.Delivery {
	t.Helper()

	body, err := json.Marshal(message)
	if err != nil {
		t.Fatalf("marshal message: %v", err)
	}

	return amqp091.Delivery{
		MessageId: message.MessageID.String(),
		Headers:   message.Headers(traceparent, ""),
		Body:      body,
	}
}

func newTestService(
	t *testing.T,
	repo Repository,
	emailSender EmailSender,
	webhookSender WebhookSender,
	publisher Publisher,
	cfg Config,
) *Service {
	t.Helper()

	return newTestServiceWithMetrics(
		t,
		repo,
		emailSender,
		webhookSender,
		publisher,
		cfg,
		observability.NewMetrics(),
	)
}

func newTestServiceWithMetrics(
	t *testing.T,
	repo Repository,
	emailSender EmailSender,
	webhookSender WebhookSender,
	publisher Publisher,
	cfg Config,
	metrics *observability.Metrics,
) *Service {
	t.Helper()

	if emailSender == nil {
		emailSender = &fakeEmailSender{}
	}
	if webhookSender == nil {
		webhookSender = &fakeWebhookSender{}
	}
	if publisher == nil {
		publisher = &fakePublisher{}
	}
	if cfg.WebhookSecretKey == nil {
		cfg.WebhookSecretKey = testSecretKey()
	}
	if cfg.RetryDelays == nil {
		cfg.RetryDelays = testRetryDelays
	}
	if cfg.Metrics == nil {
		cfg.Metrics = metrics
	}

	service, err := NewService(repo, emailSender, webhookSender, publisher, cfg)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}

	return service
}

func TestHandleEmailSuccess(t *testing.T) {
	repo := newFakeRepository()
	current := emailNotification()
	repo.notifications[current.ID] = current
	repo.templates["welcome"] = notification.Template{
		Slug:    "welcome",
		Subject: "Hello {{.name}}",
		Body:    "Hi {{.name}}, payload name: {{.payload.name}}",
	}

	sender := &fakeEmailSender{result: email.Result{ProviderStatus: 250}}
	publisher := &fakePublisher{}
	metrics := observability.NewMetrics()
	service := newTestServiceWithMetrics(t, repo, sender, nil, publisher, Config{}, metrics)

	message := testMessage(notification.ChannelEmail, 3)
	outcome, err := service.Handle(context.Background(), testDelivery(t, message, ""))
	if err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if outcome != broker.Ack {
		t.Fatalf("Handle outcome = %v, want Ack", outcome)
	}

	attempts := metricCounterValue(t, metrics, "notifyhub_delivery_attempts_total", map[string]string{
		"channel": string(notification.ChannelEmail),
		"outcome": string(notification.OutcomeSuccess),
	})
	if attempts != 1 {
		t.Errorf("notifyhub_delivery_attempts_total = %v, want 1", attempts)
	}
	durations := metricHistogramSampleCount(t, metrics, "notifyhub_delivery_duration_seconds", map[string]string{
		"channel": string(notification.ChannelEmail),
	})
	if durations != 1 {
		t.Errorf("notifyhub_delivery_duration_seconds samples = %d, want 1", durations)
	}

	if len(repo.saveResults) != 1 {
		t.Fatalf("saved attempts = %d, want 1", len(repo.saveResults))
	}
	attempt := repo.saveResults[0]
	if attempt.NotificationID != current.ID {
		t.Errorf("attempt notification = %s, want %s", attempt.NotificationID, current.ID)
	}
	if attempt.AttemptNo != 3 {
		t.Errorf("attempt number = %d, want 3", attempt.AttemptNo)
	}
	if attempt.Status != notification.StatusDelivered {
		t.Errorf("attempt status = %q, want %q", attempt.Status, notification.StatusDelivered)
	}
	if attempt.Outcome != notification.OutcomeSuccess {
		t.Errorf("attempt outcome = %q, want %q", attempt.Outcome, notification.OutcomeSuccess)
	}
	if attempt.ProviderStatus == nil || *attempt.ProviderStatus != 250 {
		t.Errorf("attempt provider status = %v, want 250", attempt.ProviderStatus)
	}
	if attempt.Error != nil || attempt.LastError != nil {
		t.Errorf("attempt error = %v, last error = %v, want nil", attempt.Error, attempt.LastError)
	}
	if attempt.StartedAt.IsZero() || attempt.FinishedAt.IsZero() {
		t.Error("attempt timestamps are zero")
	}
	if attempt.FinishedAt.Before(attempt.StartedAt) {
		t.Error("attempt finished before started")
	}

	if sender.calls != 1 || len(sender.messages) != 1 {
		t.Fatalf("email calls = %d, messages = %d, want 1", sender.calls, len(sender.messages))
	}
	sent := sender.messages[0]
	if sent.To != "user@example.com" {
		t.Errorf("email to = %q, want user@example.com", sent.To)
	}
	if sent.Subject != "Hello Ada" {
		t.Errorf("email subject = %q, want Hello Ada", sent.Subject)
	}
	if sent.TextBody != "Hi Ada, payload name: Ada" {
		t.Errorf("email body = %q, want rendered body", sent.TextBody)
	}
	if sent.NotificationID != current.ID {
		t.Errorf("email notification ID = %s, want %s", sent.NotificationID, current.ID)
	}
	if sent.MessageID != email.NewMessageID(message.MessageID) {
		t.Errorf("email message ID = %q, want %q", sent.MessageID, email.NewMessageID(message.MessageID))
	}
	if !sender.hasDeadline {
		t.Error("email sender context has no deadline")
	}
	if publisher.calls != 0 {
		t.Errorf("retry publishes = %d, want 0", publisher.calls)
	}
}

func TestHandleEmailTransient(t *testing.T) {
	repo := newFakeRepository()
	current := emailNotification()
	repo.notifications[current.ID] = current
	repo.templates["welcome"] = notification.Template{
		Slug:    "welcome",
		Subject: "Hello {{.name}}",
		Body:    "Hi {{.name}}",
	}

	sendErr := &email.SendError{Class: email.ClassTransient, Code: 451, Err: errors.New("try later")}
	sender := &fakeEmailSender{
		result: email.Result{ProviderStatus: 451},
		err:    sendErr,
	}
	publisher := &fakePublisher{}
	metrics := observability.NewMetrics()
	service := newTestServiceWithMetrics(t, repo, sender, nil, publisher, Config{}, metrics)

	publisher.onPublish = func() {
		if len(repo.saveResults) != 1 {
			t.Errorf("retry published before result save: saved = %d", len(repo.saveResults))
		}
	}

	message := testMessage(notification.ChannelEmail, 3)
	traceparent := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	outcome, err := service.Handle(context.Background(), testDelivery(t, message, traceparent))
	if err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if outcome != broker.Ack {
		t.Fatalf("Handle outcome = %v, want Ack", outcome)
	}

	if len(repo.saveResults) != 1 {
		t.Fatalf("saved attempts = %d, want 1", len(repo.saveResults))
	}
	attempt := repo.saveResults[0]
	if attempt.Status != notification.StatusRetrying {
		t.Errorf("attempt status = %q, want %q", attempt.Status, notification.StatusRetrying)
	}
	if attempt.Outcome != notification.OutcomeTransientError {
		t.Errorf("attempt outcome = %q, want %q", attempt.Outcome, notification.OutcomeTransientError)
	}
	if attempt.ProviderStatus == nil || *attempt.ProviderStatus != 451 {
		t.Errorf("attempt provider status = %v, want 451", attempt.ProviderStatus)
	}
	if attempt.Error == nil || *attempt.Error != sendErr.Error() {
		t.Errorf("attempt error = %v, want %q", attempt.Error, sendErr.Error())
	}
	if attempt.LastError == nil || *attempt.LastError != sendErr.Error() {
		t.Errorf("attempt last error = %v, want %q", attempt.LastError, sendErr.Error())
	}
	if attempt.AttemptNo != 3 {
		t.Errorf("attempt number = %d, want 3", attempt.AttemptNo)
	}

	if publisher.calls != 1 {
		t.Fatalf("retry publishes = %d, want 1", publisher.calls)
	}
	published := publisher.last
	if published.exchange != broker.ExchangeRetry {
		t.Errorf("retry exchange = %q, want %q", published.exchange, broker.ExchangeRetry)
	}
	if published.routingKey != "retry.email.300ms" {
		t.Errorf("retry routing key = %q, want retry.email.300ms", published.routingKey)
	}
	if published.message.MessageID != message.MessageID {
		t.Errorf("retry message ID = %s, want %s", published.message.MessageID, message.MessageID)
	}
	if published.message.NotificationID != message.NotificationID {
		t.Errorf("retry notification = %s, want %s", published.message.NotificationID, message.NotificationID)
	}
	if published.message.Channel != message.Channel {
		t.Errorf("retry channel = %q, want %q", published.message.Channel, message.Channel)
	}
	if published.message.Attempt != 4 {
		t.Errorf("retry attempt = %d, want 4", published.message.Attempt)
	}
	if published.traceparent != traceparent {
		t.Errorf("retry traceparent = %q, want %q", published.traceparent, traceparent)
	}
	if published.lastError != sendErr.Error() {
		t.Errorf("retry last error = %q, want %q", published.lastError, sendErr.Error())
	}
	afterRetry := metricCounterValue(t, metrics, "notifyhub_retry_scheduled_total", map[string]string{
		"channel": string(notification.ChannelEmail),
	})
	if afterRetry != 1 {
		t.Errorf("notifyhub_retry_scheduled_total = %v, want 1", afterRetry)
	}
	if len(sender.messages) != 1 {
		t.Fatalf("email messages = %d, want 1", len(sender.messages))
	}
	if sender.messages[0].MessageID != email.NewMessageID(message.MessageID) {
		t.Errorf("email Message-ID = %q, want %q",
			sender.messages[0].MessageID,
			email.NewMessageID(message.MessageID),
		)
	}
}

func TestHandleEmailPermanent(t *testing.T) {
	repo := newFakeRepository()
	current := emailNotification()
	repo.notifications[current.ID] = current
	repo.templates["welcome"] = notification.Template{
		Slug:    "welcome",
		Subject: "Hello {{.name}}",
		Body:    "Hi {{.name}}",
	}

	sendErr := &email.SendError{Class: email.ClassPermanent, Code: 550, Err: errors.New("mailbox unavailable")}
	sender := &fakeEmailSender{
		result: email.Result{ProviderStatus: 550},
		err:    sendErr,
	}
	publisher := &fakePublisher{}
	metrics := observability.NewMetrics()
	service := newTestServiceWithMetrics(t, repo, sender, nil, publisher, Config{}, metrics)

	publisher.onPublish = func() {
		if len(repo.saveResults) != 1 {
			t.Errorf("dlq published before result save: saved = %d", len(repo.saveResults))
		}
	}

	outcome, err := service.Handle(
		context.Background(),
		testDelivery(t, testMessage(notification.ChannelEmail, 1), ""),
	)
	if err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if outcome != broker.Ack {
		t.Fatalf("Handle outcome = %v, want Ack", outcome)
	}

	if len(repo.saveResults) != 1 {
		t.Fatalf("saved attempts = %d, want 1", len(repo.saveResults))
	}
	attempt := repo.saveResults[0]
	if attempt.Status != notification.StatusFailed {
		t.Errorf("attempt status = %q, want %q", attempt.Status, notification.StatusFailed)
	}
	if attempt.Outcome != notification.OutcomePermanentError {
		t.Errorf("attempt outcome = %q, want %q", attempt.Outcome, notification.OutcomePermanentError)
	}
	if attempt.Error == nil || !strings.Contains(*attempt.Error, "mailbox unavailable") {
		t.Errorf("attempt error = %v, want mailbox unavailable", attempt.Error)
	}
	if attempt.ProviderStatus == nil || *attempt.ProviderStatus != 550 {
		t.Errorf("attempt provider status = %v, want 550", attempt.ProviderStatus)
	}
	if publisher.calls != 1 {
		t.Fatalf("publisher calls = %d, want 1 dlq publish", publisher.calls)
	}
	published := publisher.last
	if published.exchange != broker.ExchangeDLX {
		t.Errorf("dlq exchange = %q, want %q", published.exchange, broker.ExchangeDLX)
	}
	if published.routingKey != string(notification.ChannelEmail) {
		t.Errorf("dlq routing key = %q, want %q", published.routingKey, notification.ChannelEmail)
	}
	if published.message.Attempt != 1 {
		t.Errorf("dlq attempt = %d, want 1", published.message.Attempt)
	}
	if published.lastError != sendErr.Error() {
		t.Errorf("dlq last error = %q, want %q", published.lastError, sendErr.Error())
	}
	afterDLQ := metricCounterValue(t, metrics, "notifyhub_dlq_total", map[string]string{
		"channel": string(notification.ChannelEmail),
	})
	if afterDLQ != 1 {
		t.Errorf("notifyhub_dlq_total = %v, want 1", afterDLQ)
	}
}

func TestHandleProviderErrorMetrics(t *testing.T) {
	t.Run("email transient", func(t *testing.T) {
		repo := newFakeRepository()
		current := emailNotification()
		repo.notifications[current.ID] = current
		repo.templates["welcome"] = notification.Template{
			Slug:    "welcome",
			Subject: "Hello {{.name}}",
			Body:    "Hi {{.name}}",
		}

		sender := &fakeEmailSender{
			result: email.Result{ProviderStatus: 451},
			err: &email.SendError{
				Class: email.ClassTransient,
				Code:  451,
				Err:   errors.New("try later"),
			},
		}
		metrics := observability.NewMetrics()
		service := newTestServiceWithMetrics(t, repo, sender, nil, &fakePublisher{}, Config{}, metrics)

		outcome, err := service.Handle(
			context.Background(),
			testDelivery(t, testMessage(notification.ChannelEmail, 1), ""),
		)
		if err != nil {
			t.Fatalf("Handle: %v", err)
		}
		if outcome != broker.Ack {
			t.Fatalf("Handle outcome = %v, want Ack", outcome)
		}

		got := metricCounterValue(t, metrics, "notifyhub_provider_errors_total", map[string]string{
			"channel": string(notification.ChannelEmail),
			"class":   "transient",
		})
		if got != 1 {
			t.Errorf("notifyhub_provider_errors_total{email,transient} = %v, want 1", got)
		}
		wrongClass := metricCounterValue(t, metrics, "notifyhub_provider_errors_total", map[string]string{
			"channel": string(notification.ChannelEmail),
			"class":   "permanent",
		})
		if wrongClass != 0 {
			t.Errorf("notifyhub_provider_errors_total{email,permanent} = %v, want 0", wrongClass)
		}
	})

	t.Run("webhook permanent", func(t *testing.T) {
		key := testSecretKey()
		nonce, ciphertext, err := secretbox.Seal(key, []byte("top-secret"), testEndpointID[:])
		if err != nil {
			t.Fatalf("Seal: %v", err)
		}

		endpointID := testEndpointID
		repo := newFakeRepository()
		current := notification.Notification{
			ID:                testNotificationID,
			Channel:           notification.ChannelWebhook,
			WebhookEndpointID: &endpointID,
			Payload:           json.RawMessage(`{"event":"created"}`),
			Status:            notification.StatusPending,
		}
		repo.notifications[current.ID] = current
		repo.endpoints[endpointID] = notification.WebhookEndpoint{
			ID:               endpointID,
			URL:              "https://example.com/hook",
			SecretNonce:      nonce,
			SecretCiphertext: ciphertext,
			Enabled:          true,
		}

		sender := &fakeWebhookSender{
			err: &webhook.ProviderError{
				Class:      webhook.Permanent,
				StatusCode: 400,
				Message:    "bad request",
			},
		}
		metrics := observability.NewMetrics()
		service := newTestServiceWithMetrics(t, repo, nil, sender, &fakePublisher{}, Config{}, metrics)

		outcome, err := service.Handle(
			context.Background(),
			testDelivery(t, testMessage(notification.ChannelWebhook, 1), ""),
		)
		if err != nil {
			t.Fatalf("Handle: %v", err)
		}
		if outcome != broker.Ack {
			t.Fatalf("Handle outcome = %v, want Ack", outcome)
		}

		got := metricCounterValue(t, metrics, "notifyhub_provider_errors_total", map[string]string{
			"channel": string(notification.ChannelWebhook),
			"class":   "permanent",
		})
		if got != 1 {
			t.Errorf("notifyhub_provider_errors_total{webhook,permanent} = %v, want 1", got)
		}
	})
}

func TestHandleTransientExhausted(t *testing.T) {
	repo := newFakeRepository()
	current := emailNotification()
	repo.notifications[current.ID] = current
	repo.templates["welcome"] = notification.Template{
		Slug:    "welcome",
		Subject: "Hello {{.name}}",
		Body:    "Hi {{.name}}",
	}

	sendErr := &email.SendError{Class: email.ClassTransient, Code: 451, Err: errors.New("try later")}
	sender := &fakeEmailSender{
		result: email.Result{ProviderStatus: 451},
		err:    sendErr,
	}
	publisher := &fakePublisher{}
	metrics := observability.NewMetrics()
	service := newTestServiceWithMetrics(t, repo, sender, nil, publisher, Config{}, metrics)

	message := testMessage(notification.ChannelEmail, 5)
	outcome, err := service.Handle(context.Background(), testDelivery(t, message, ""))
	if err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if outcome != broker.Ack {
		t.Fatalf("Handle outcome = %v, want Ack", outcome)
	}

	if len(repo.saveResults) != 1 {
		t.Fatalf("saved attempts = %d, want 1", len(repo.saveResults))
	}
	attempt := repo.saveResults[0]
	if attempt.Status != notification.StatusDead {
		t.Errorf("attempt status = %q, want %q", attempt.Status, notification.StatusDead)
	}
	if attempt.Outcome != notification.OutcomeTransientError {
		t.Errorf("attempt outcome = %q, want %q", attempt.Outcome, notification.OutcomeTransientError)
	}
	if attempt.LastError == nil || !strings.Contains(*attempt.LastError, "try later") {
		t.Errorf("attempt last error = %v, want transient error", attempt.LastError)
	}
	if publisher.calls != 1 {
		t.Fatalf("publisher calls = %d, want 1 dlq publish", publisher.calls)
	}
	published := publisher.last
	if published.exchange != broker.ExchangeDLX {
		t.Errorf("dlq exchange = %q, want %q", published.exchange, broker.ExchangeDLX)
	}
	if published.routingKey != string(notification.ChannelEmail) {
		t.Errorf("dlq routing key = %q, want %q", published.routingKey, notification.ChannelEmail)
	}
	if published.message.Attempt != 5 {
		t.Errorf("dlq attempt = %d, want 5", published.message.Attempt)
	}
	afterDLQ := metricCounterValue(t, metrics, "notifyhub_dlq_total", map[string]string{
		"channel": string(notification.ChannelEmail),
	})
	if afterDLQ != 1 {
		t.Errorf("notifyhub_dlq_total = %v, want 1", afterDLQ)
	}
}

func TestHandleWebhookSuccess(t *testing.T) {
	key := testSecretKey()
	secret := []byte("top-secret")
	nonce, ciphertext, err := secretbox.Seal(key, secret, testEndpointID[:])
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}

	endpointID := testEndpointID
	repo := newFakeRepository()
	current := notification.Notification{
		ID:                testNotificationID,
		Channel:           notification.ChannelWebhook,
		WebhookEndpointID: &endpointID,
		Payload:           json.RawMessage(`{"event":"created"}`),
		Status:            notification.StatusPending,
	}
	repo.notifications[current.ID] = current
	repo.endpoints[endpointID] = notification.WebhookEndpoint{
		ID:               endpointID,
		URL:              "https://example.com/hook",
		SecretNonce:      nonce,
		SecretCiphertext: ciphertext,
		Enabled:          true,
	}

	sender := &fakeWebhookSender{result: webhook.Result{ProviderStatus: 202}}
	publisher := &fakePublisher{}
	service := newTestService(t, repo, nil, sender, publisher, Config{})

	message := testMessage(notification.ChannelWebhook, 2)
	outcome, err := service.Handle(context.Background(), testDelivery(t, message, ""))
	if err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if outcome != broker.Ack {
		t.Fatalf("Handle outcome = %v, want Ack", outcome)
	}

	if sender.calls != 1 || len(sender.messages) != 1 {
		t.Fatalf("webhook calls = %d, messages = %d, want 1", sender.calls, len(sender.messages))
	}
	sent := sender.messages[0]
	if sent.EndpointID != endpointID {
		t.Errorf("webhook endpoint = %s, want %s", sent.EndpointID, endpointID)
	}
	if sent.URL != "https://example.com/hook" {
		t.Errorf("webhook URL = %q, want https://example.com/hook", sent.URL)
	}
	wantSecret := []byte(base64.RawURLEncoding.EncodeToString(secret))
	if !bytes.Equal(sent.Secret, wantSecret) {
		t.Errorf("webhook secret = %q, want %q", sent.Secret, wantSecret)
	}
	if !bytes.Equal(sent.Body, current.Payload) {
		t.Errorf("webhook body = %q, want %q", sent.Body, current.Payload)
	}
	if sent.MessageID != message.MessageID {
		t.Errorf("webhook message ID = %s, want %s", sent.MessageID, message.MessageID)
	}
	if sent.Attempt != message.Attempt {
		t.Errorf("webhook attempt = %d, want %d", sent.Attempt, message.Attempt)
	}
	if sent.NotificationID != current.ID {
		t.Errorf("webhook notification = %s, want %s", sent.NotificationID, current.ID)
	}
	if !sender.hasDeadline {
		t.Error("webhook sender context has no deadline")
	}

	if len(repo.saveResults) != 1 {
		t.Fatalf("saved attempts = %d, want 1", len(repo.saveResults))
	}
	attempt := repo.saveResults[0]
	if attempt.Status != notification.StatusDelivered {
		t.Errorf("attempt status = %q, want %q", attempt.Status, notification.StatusDelivered)
	}
	if attempt.Outcome != notification.OutcomeSuccess {
		t.Errorf("attempt outcome = %q, want %q", attempt.Outcome, notification.OutcomeSuccess)
	}
	if attempt.ProviderStatus == nil || *attempt.ProviderStatus != 202 {
		t.Errorf("attempt provider status = %v, want 202", attempt.ProviderStatus)
	}
	if publisher.calls != 0 {
		t.Errorf("retry publishes = %d, want 0", publisher.calls)
	}
}

func TestHandleWebhookDisabled(t *testing.T) {
	key := testSecretKey()
	secret := []byte("top-secret")
	nonce, ciphertext, err := secretbox.Seal(key, secret, testEndpointID[:])
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}

	endpointID := testEndpointID
	repo := newFakeRepository()
	current := notification.Notification{
		ID:                testNotificationID,
		Channel:           notification.ChannelWebhook,
		WebhookEndpointID: &endpointID,
		Payload:           json.RawMessage(`{"event":"created"}`),
		Status:            notification.StatusPending,
	}
	repo.notifications[current.ID] = current
	repo.endpoints[endpointID] = notification.WebhookEndpoint{
		ID:               endpointID,
		URL:              "https://example.com/hook",
		SecretNonce:      nonce,
		SecretCiphertext: ciphertext,
		Enabled:          false,
	}

	sender := &fakeWebhookSender{}
	publisher := &fakePublisher{}
	service := newTestService(t, repo, nil, sender, publisher, Config{})

	outcome, err := service.Handle(
		context.Background(),
		testDelivery(t, testMessage(notification.ChannelWebhook, 1), ""),
	)
	if err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if outcome != broker.Ack {
		t.Fatalf("Handle outcome = %v, want Ack", outcome)
	}
	if sender.calls != 0 {
		t.Errorf("webhook calls = %d, want 0", sender.calls)
	}
	if publisher.calls != 1 {
		t.Fatalf("publisher calls = %d, want 1 dlq publish", publisher.calls)
	}
	published := publisher.last
	if published.exchange != broker.ExchangeDLX {
		t.Errorf("dlq exchange = %q, want %q", published.exchange, broker.ExchangeDLX)
	}
	if published.routingKey != string(notification.ChannelWebhook) {
		t.Errorf("dlq routing key = %q, want %q", published.routingKey, notification.ChannelWebhook)
	}
	if published.message.Attempt != 1 {
		t.Errorf("dlq attempt = %d, want 1", published.message.Attempt)
	}
	if !strings.Contains(published.lastError, "disabled") {
		t.Errorf("dlq last error = %q, want disabled endpoint error", published.lastError)
	}

	if len(repo.saveResults) != 1 {
		t.Fatalf("saved attempts = %d, want 1", len(repo.saveResults))
	}
	attempt := repo.saveResults[0]
	if attempt.Status != notification.StatusFailed {
		t.Errorf("attempt status = %q, want %q", attempt.Status, notification.StatusFailed)
	}
	if attempt.Outcome != notification.OutcomePermanentError {
		t.Errorf("attempt outcome = %q, want %q", attempt.Outcome, notification.OutcomePermanentError)
	}
	if attempt.ProviderStatus != nil {
		t.Errorf("attempt provider status = %v, want nil", attempt.ProviderStatus)
	}
	if attempt.Error == nil || !strings.Contains(*attempt.Error, "disabled") {
		t.Errorf("attempt error = %v, want disabled", attempt.Error)
	}
}

func TestHandleTerminalStatus(t *testing.T) {
	statuses := []notification.Status{
		notification.StatusDelivered,
		notification.StatusCanceled,
		notification.StatusFailed,
		notification.StatusDead,
	}

	for _, status := range statuses {
		t.Run(string(status), func(t *testing.T) {
			repo := newFakeRepository()
			current := emailNotification()
			current.Status = status
			repo.notifications[current.ID] = current

			sender := &fakeEmailSender{}
			publisher := &fakePublisher{}
			service := newTestService(t, repo, sender, nil, publisher, Config{})

			outcome, err := service.Handle(
				context.Background(),
				testDelivery(t, testMessage(notification.ChannelEmail, 1), ""),
			)
			if err != nil {
				t.Fatalf("Handle: %v", err)
			}
			if outcome != broker.Ack {
				t.Fatalf("Handle outcome = %v, want Ack", outcome)
			}
			if sender.calls != 0 {
				t.Errorf("email calls = %d, want 0", sender.calls)
			}
			if len(repo.saveResults) != 0 {
				t.Errorf("saved attempts = %d, want 0", len(repo.saveResults))
			}
			if publisher.calls != 0 {
				t.Errorf("publisher calls = %d, want 0", publisher.calls)
			}
		})
	}
}

func TestHandleDuplicate(t *testing.T) {
	repo := newFakeRepository()
	repo.lockAcquired = false

	sender := &fakeEmailSender{}
	publisher := &fakePublisher{}
	metrics := observability.NewMetrics()
	service := newTestServiceWithMetrics(t, repo, sender, nil, publisher, Config{}, metrics)

	outcome, err := service.Handle(
		context.Background(),
		testDelivery(t, testMessage(notification.ChannelEmail, 1), ""),
	)
	if err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if outcome != broker.Ack {
		t.Fatalf("Handle outcome = %v, want Ack", outcome)
	}
	after := metricCounterValue(t, metrics, "notifyhub_worker_duplicate_total", map[string]string{
		"channel": string(notification.ChannelEmail),
	})
	if after != 1 {
		t.Errorf("notifyhub_worker_duplicate_total = %v, want 1", after)
	}
	if repo.lockCalls != 1 {
		t.Errorf("lock calls = %d, want 1", repo.lockCalls)
	}
	if repo.getCalls != 0 {
		t.Errorf("notification gets = %d, want 0", repo.getCalls)
	}
	if sender.calls != 0 {
		t.Errorf("email calls = %d, want 0", sender.calls)
	}
	if len(repo.saveResults) != 0 {
		t.Errorf("saved attempts = %d, want 0", len(repo.saveResults))
	}
	if publisher.calls != 0 {
		t.Errorf("retry publishes = %d, want 0", publisher.calls)
	}
}

func TestHandleSaveResultError(t *testing.T) {
	repo := newFakeRepository()
	current := emailNotification()
	repo.notifications[current.ID] = current
	repo.templates["welcome"] = notification.Template{
		Slug:    "welcome",
		Subject: "Hello {{.name}}",
		Body:    "Hi {{.name}}",
	}
	repo.saveErr = errors.New("database unavailable")

	sender := &fakeEmailSender{result: email.Result{ProviderStatus: 250}}
	publisher := &fakePublisher{}
	service := newTestService(t, repo, sender, nil, publisher, Config{})

	_, err := service.Handle(
		context.Background(),
		testDelivery(t, testMessage(notification.ChannelEmail, 1), ""),
	)
	if err == nil {
		t.Fatal("Handle error = nil, want save error")
	}
	if !strings.Contains(err.Error(), "database unavailable") {
		t.Errorf("Handle error = %v, want database unavailable", err)
	}
	if len(repo.saveResults) != 1 {
		t.Errorf("saved attempts = %d, want 1", len(repo.saveResults))
	}
	if publisher.calls != 0 {
		t.Errorf("retry publishes = %d, want 0", publisher.calls)
	}
}

func TestCrashWindowAfterSendBeforeSaveAllowsDuplicate(t *testing.T) {
	repo := newFakeRepository()
	current := emailNotification()
	repo.notifications[current.ID] = current
	repo.templates["welcome"] = notification.Template{
		Slug:    "welcome",
		Subject: "Hello {{.name}}",
		Body:    "Hi {{.name}}",
	}
	repo.saveErr = errors.New("database unavailable")

	sender := &fakeEmailSender{result: email.Result{ProviderStatus: 250}}
	publisher := &fakePublisher{}
	service := newTestService(t, repo, sender, nil, publisher, Config{})

	message := testMessage(notification.ChannelEmail, 1)
	delivery := testDelivery(t, message, "")

	if _, err := service.Handle(context.Background(), delivery); err == nil {
		t.Fatal("first Handle error = nil, want save error")
	}
	if sender.calls != 1 {
		t.Fatalf("email calls after failed save = %d, want 1", sender.calls)
	}

	// Падение после отправки до commit оставляет окно дубля: провайдер
	// вызывается повторно, получатель дедуплицирует по delivery ID.
	repo.saveErr = nil
	outcome, err := service.Handle(context.Background(), delivery)
	if err != nil {
		t.Fatalf("second Handle: %v", err)
	}
	if outcome != broker.Ack {
		t.Fatalf("second Handle outcome = %v, want Ack", outcome)
	}
	if sender.calls != 2 {
		t.Errorf("email calls after redelivery = %d, want 2", sender.calls)
	}
	if sender.messages[0].MessageID != sender.messages[1].MessageID {
		t.Errorf("Message-ID changed after redelivery: %q != %q",
			sender.messages[0].MessageID,
			sender.messages[1].MessageID,
		)
	}
	if len(repo.saveResults) != 2 {
		t.Errorf("saved attempts = %d, want 2", len(repo.saveResults))
	}
}

func TestHandleRetryPublishError(t *testing.T) {
	repo := newFakeRepository()
	current := emailNotification()
	repo.notifications[current.ID] = current
	repo.templates["welcome"] = notification.Template{
		Slug:    "welcome",
		Subject: "Hello {{.name}}",
		Body:    "Hi {{.name}}",
	}

	sendErr := &email.SendError{Class: email.ClassTransient, Code: 451, Err: errors.New("try later")}
	sender := &fakeEmailSender{
		result: email.Result{ProviderStatus: 451},
		err:    sendErr,
	}
	publisher := &fakePublisher{err: errors.New("broker unavailable")}
	service := newTestService(t, repo, sender, nil, publisher, Config{})

	_, err := service.Handle(
		context.Background(),
		testDelivery(t, testMessage(notification.ChannelEmail, 2), ""),
	)
	if err == nil {
		t.Fatal("Handle error = nil, want publish error")
	}
	if !strings.Contains(err.Error(), "broker unavailable") {
		t.Errorf("Handle error = %v, want broker unavailable", err)
	}
	if len(repo.saveResults) != 1 {
		t.Fatalf("saved attempts = %d, want 1", len(repo.saveResults))
	}
	if repo.saveResults[0].Status != notification.StatusRetrying {
		t.Errorf("attempt status = %q, want %q", repo.saveResults[0].Status, notification.StatusRetrying)
	}
	if publisher.calls != 1 {
		t.Errorf("publisher calls = %d, want 1", publisher.calls)
	}
	if repo.saveResults[0].AttemptNo != 2 {
		t.Errorf("attempt number = %d, want 2", repo.saveResults[0].AttemptNo)
	}
	if publisher.last.routingKey != "retry.email.200ms" {
		t.Errorf("retry routing key = %q, want retry.email.200ms", publisher.last.routingKey)
	}
}

func TestHandleDLQPublishError(t *testing.T) {
	repo := newFakeRepository()
	current := emailNotification()
	repo.notifications[current.ID] = current
	repo.templates["welcome"] = notification.Template{
		Slug:    "welcome",
		Subject: "Hello {{.name}}",
		Body:    "Hi {{.name}}",
	}

	sendErr := &email.SendError{Class: email.ClassPermanent, Code: 550, Err: errors.New("mailbox unavailable")}
	sender := &fakeEmailSender{
		result: email.Result{ProviderStatus: 550},
		err:    sendErr,
	}
	publisher := &fakePublisher{err: errors.New("broker unavailable")}
	service := newTestService(t, repo, sender, nil, publisher, Config{})

	_, err := service.Handle(
		context.Background(),
		testDelivery(t, testMessage(notification.ChannelEmail, 1), ""),
	)
	if err == nil {
		t.Fatal("Handle error = nil, want dlq publish error")
	}
	if !strings.Contains(err.Error(), "broker unavailable") {
		t.Errorf("Handle error = %v, want broker unavailable", err)
	}
	if len(repo.saveResults) != 1 {
		t.Fatalf("saved attempts = %d, want 1", len(repo.saveResults))
	}
	if repo.saveResults[0].Status != notification.StatusFailed {
		t.Errorf("attempt status = %q, want %q", repo.saveResults[0].Status, notification.StatusFailed)
	}
	if publisher.calls != 1 {
		t.Errorf("publisher calls = %d, want 1", publisher.calls)
	}
	if publisher.last.exchange != broker.ExchangeDLX {
		t.Errorf("publish exchange = %q, want %q", publisher.last.exchange, broker.ExchangeDLX)
	}
}

func TestHandleInvalidBody(t *testing.T) {
	repo := newFakeRepository()
	sender := &fakeEmailSender{}
	publisher := &fakePublisher{}
	service := newTestService(t, repo, sender, nil, publisher, Config{})

	delivery := amqp091.Delivery{
		Body: []byte(`{"message_id":`),
		Headers: amqp091.Table{
			broker.HeaderMessageID:      testMessageID.String(),
			broker.HeaderNotificationID: testNotificationID.String(),
			broker.HeaderChannel:        string(notification.ChannelEmail),
			broker.HeaderAttempt:        int32(1),
		},
	}

	outcome, err := service.Handle(context.Background(), delivery)
	if err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if outcome != broker.NackDrop {
		t.Fatalf("Handle outcome = %v, want NackDrop", outcome)
	}
	if repo.lockCalls != 0 {
		t.Errorf("lock calls = %d, want 0", repo.lockCalls)
	}
	if sender.calls != 0 {
		t.Errorf("email calls = %d, want 0", sender.calls)
	}
	if len(repo.saveResults) != 0 {
		t.Errorf("saved attempts = %d, want 0", len(repo.saveResults))
	}
}

func TestHandlePanicRecovery(t *testing.T) {
	repo := newFakeRepository()
	current := emailNotification()
	repo.notifications[current.ID] = current
	repo.templates["welcome"] = notification.Template{
		Slug:    "welcome",
		Subject: "Hello {{.name}}",
		Body:    "Hi {{.name}}",
	}

	sender := &fakeEmailSender{
		result:     email.Result{ProviderStatus: 250},
		panicCalls: 1,
	}
	publisher := &fakePublisher{}

	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	metrics := observability.NewMetrics()
	service := newTestServiceWithMetrics(
		t,
		repo,
		sender,
		nil,
		publisher,
		Config{Logger: logger},
		metrics,
	)

	outcome, err := service.Handle(
		context.Background(),
		testDelivery(t, testMessage(notification.ChannelEmail, 1), ""),
	)
	if err != nil {
		t.Fatalf("Handle panic: %v", err)
	}
	if outcome != broker.NackDrop {
		t.Fatalf("Handle outcome = %v, want NackDrop", outcome)
	}
	after := metricCounterValue(t, metrics, "notifyhub_worker_panic_total", nil)
	if after != 1 {
		t.Errorf("notifyhub_worker_panic_total = %v, want 1", after)
	}
	if len(repo.saveResults) != 0 {
		t.Errorf("saved attempts after panic = %d, want 0", len(repo.saveResults))
	}
	if strings.Contains(logs.String(), "email sender panic") {
		t.Error("panic value leaked to logs")
	}

	outcome, err = service.Handle(
		context.Background(),
		testDelivery(t, testMessage(notification.ChannelEmail, 1), ""),
	)
	if err != nil {
		t.Fatalf("Handle after panic: %v", err)
	}
	if outcome != broker.Ack {
		t.Fatalf("Handle after panic outcome = %v, want Ack", outcome)
	}
	if sender.calls != 2 {
		t.Errorf("email calls = %d, want 2", sender.calls)
	}
	if len(repo.saveResults) != 1 {
		t.Errorf("saved attempts after recovery = %d, want 1", len(repo.saveResults))
	}
}

func TestHandleLogsDoNotLeakContent(t *testing.T) {
	t.Run("email", func(t *testing.T) {
		const (
			bodyMarker    = "confidential-body-marker"
			subjectMarker = "confidential-subject-marker"
			recipient     = "secret-user@example.com"
			payloadMarker = "confidential-payload-marker"
		)

		repo := newFakeRepository()
		current := emailNotification()
		current.Email = stringPtr(recipient)
		current.TemplateSlug = stringPtr("logs")
		current.Payload = json.RawMessage(`{"value":"` + payloadMarker + `"}`)
		repo.notifications[current.ID] = current
		repo.templates["logs"] = notification.Template{
			Slug:    "logs",
			Subject: subjectMarker,
			Body:    bodyMarker,
		}

		sendErr := &email.SendError{
			Class: email.ClassTransient,
			Code:  451,
			Err: fmt.Errorf(
				"send body=%s subject=%s to=%s",
				bodyMarker,
				subjectMarker,
				recipient,
			),
		}
		sender := &fakeEmailSender{err: sendErr}
		publisher := &fakePublisher{}

		var logs bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
		service := newTestService(t, repo, sender, nil, publisher, Config{Logger: logger})

		outcome, err := service.Handle(
			context.Background(),
			testDelivery(t, testMessage(notification.ChannelEmail, 1), ""),
		)
		if err != nil {
			t.Fatalf("Handle: %v", err)
		}
		if outcome != broker.Ack {
			t.Fatalf("Handle outcome = %v, want Ack", outcome)
		}

		output := logs.String()
		for _, value := range []string{bodyMarker, subjectMarker, recipient, payloadMarker} {
			if strings.Contains(output, value) {
				t.Errorf("logs contain sensitive value %q", value)
			}
		}
		if !strings.Contains(output, current.ID.String()) {
			t.Error("logs contain no notification ID")
		}
	})

	t.Run("webhook", func(t *testing.T) {
		const (
			secretMarker  = "confidential-webhook-secret"
			payloadMarker = "confidential-payload-marker"
		)

		key := testSecretKey()
		secret := []byte(secretMarker)
		nonce, ciphertext, err := secretbox.Seal(key, secret, testEndpointID[:])
		if err != nil {
			t.Fatalf("Seal: %v", err)
		}

		endpointID := testEndpointID
		repo := newFakeRepository()
		current := notification.Notification{
			ID:                testNotificationID,
			Channel:           notification.ChannelWebhook,
			WebhookEndpointID: &endpointID,
			Payload:           json.RawMessage(`{"value":"` + payloadMarker + `"}`),
			Status:            notification.StatusPending,
		}
		repo.notifications[current.ID] = current
		repo.endpoints[endpointID] = notification.WebhookEndpoint{
			ID:               endpointID,
			URL:              "https://example.com/hook",
			SecretNonce:      nonce,
			SecretCiphertext: ciphertext,
			Enabled:          true,
		}

		sender := &fakeWebhookSender{
			err: fmt.Errorf("send secret=%s body=%s", secretMarker, current.Payload),
		}
		publisher := &fakePublisher{}

		var logs bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
		service := newTestService(t, repo, nil, sender, publisher, Config{Logger: logger})

		outcome, err := service.Handle(
			context.Background(),
			testDelivery(t, testMessage(notification.ChannelWebhook, 1), ""),
		)
		if err != nil {
			t.Fatalf("Handle: %v", err)
		}
		if outcome != broker.Ack {
			t.Fatalf("Handle outcome = %v, want Ack", outcome)
		}

		output := logs.String()
		for _, value := range []string{secretMarker, payloadMarker} {
			if strings.Contains(output, value) {
				t.Errorf("logs contain sensitive value %q", value)
			}
		}
		if !strings.Contains(output, current.ID.String()) {
			t.Error("logs contain no notification ID")
		}
	})
}

func TestHandleLogsClassificationReason(t *testing.T) {
	repo := newFakeRepository()
	current := emailNotification()
	repo.notifications[current.ID] = current
	repo.templates["welcome"] = notification.Template{
		Slug:    "welcome",
		Subject: "Hello {{.name}}",
		Body:    "Hi {{.name}}",
	}

	sender := &fakeEmailSender{
		result: email.Result{ProviderStatus: 451},
		err: &email.SendError{
			Class: email.ClassTransient,
			Code:  451,
			Err:   errors.New("try later"),
		},
	}
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	service := newTestService(t, repo, sender, nil, &fakePublisher{}, Config{Logger: logger})

	if _, err := service.Handle(
		context.Background(),
		testDelivery(t, testMessage(notification.ChannelEmail, 1), ""),
	); err != nil {
		t.Fatalf("Handle: %v", err)
	}

	logged := logs.String()
	for _, want := range []string{
		"class=transient",
		"reason=smtp_4xx",
		"action=retry",
	} {
		if !strings.Contains(logged, want) {
			t.Errorf("log does not contain %q: %s", want, logged)
		}
	}
}

func TestNewServiceConfig(t *testing.T) {
	repo := newFakeRepository()
	emailSender := &fakeEmailSender{}
	webhookSender := &fakeWebhookSender{}
	publisher := &fakePublisher{}
	key := testSecretKey()

	customDelays := []time.Duration{time.Second, 2 * time.Second}
	service, err := NewService(repo, emailSender, webhookSender, publisher, Config{
		RetryDelays:      customDelays,
		WebhookSecretKey: key,
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	if service.deliveryTimeout != defaultDeliveryTimeout {
		t.Errorf("delivery timeout = %s, want %s", service.deliveryTimeout, defaultDeliveryTimeout)
	}
	if service.retryPlan.MaxAttempts() != len(customDelays)+1 {
		t.Errorf("max attempts = %d, want %d", service.retryPlan.MaxAttempts(), len(customDelays)+1)
	}
	delays := service.retryPlan.Delays()
	if len(delays) != len(customDelays) || delays[0] != customDelays[0] {
		t.Errorf("retry delays = %v, want %v", delays, customDelays)
	}
	customDelays[0] = 0
	if service.retryPlan.Delays()[0] == 0 {
		t.Error("service retry delays alias config slice")
	}
	key[0] = 0
	if service.webhookSecretKey[0] == 0 {
		t.Error("service key aliases config key")
	}

	tests := []struct {
		name      string
		repo      Repository
		email     EmailSender
		webhook   WebhookSender
		publisher Publisher
		config    Config
	}{
		{
			name:      "nil repository",
			email:     emailSender,
			webhook:   webhookSender,
			publisher: publisher,
			config:    Config{RetryDelays: testRetryDelays, WebhookSecretKey: testSecretKey()},
		},
		{
			name:      "nil email sender",
			repo:      repo,
			webhook:   webhookSender,
			publisher: publisher,
			config:    Config{RetryDelays: testRetryDelays, WebhookSecretKey: testSecretKey()},
		},
		{
			name:      "nil webhook sender",
			repo:      repo,
			email:     emailSender,
			publisher: publisher,
			config:    Config{RetryDelays: testRetryDelays, WebhookSecretKey: testSecretKey()},
		},
		{
			name:    "nil publisher",
			repo:    repo,
			email:   emailSender,
			webhook: webhookSender,
			config:  Config{RetryDelays: testRetryDelays, WebhookSecretKey: testSecretKey()},
		},
		{
			name:      "short key",
			repo:      repo,
			email:     emailSender,
			webhook:   webhookSender,
			publisher: publisher,
			config: Config{
				RetryDelays:      testRetryDelays,
				WebhookSecretKey: testSecretKey()[:secretbox.KeySize-1],
			},
		},
		{
			name:      "negative timeout",
			repo:      repo,
			email:     emailSender,
			webhook:   webhookSender,
			publisher: publisher,
			config: Config{
				DeliveryTimeout:  -time.Second,
				RetryDelays:      testRetryDelays,
				WebhookSecretKey: testSecretKey(),
			},
		},
		{
			name:      "empty retry delays",
			repo:      repo,
			email:     emailSender,
			webhook:   webhookSender,
			publisher: publisher,
			config:    Config{WebhookSecretKey: testSecretKey()},
		},
		{
			name:      "invalid retry delays",
			repo:      repo,
			email:     emailSender,
			webhook:   webhookSender,
			publisher: publisher,
			config: Config{
				RetryDelays:      []time.Duration{time.Second, time.Second},
				WebhookSecretKey: testSecretKey(),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := NewService(
				tt.repo,
				tt.email,
				tt.webhook,
				tt.publisher,
				tt.config,
			); err == nil {
				t.Fatal("NewService error = nil, want error")
			}
		})
	}
}

func installWorkerTraceRecorder(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()

	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	previousProvider := otel.GetTracerProvider()
	previousPropagator := otel.GetTextMapPropagator()
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})

	t.Cleanup(func() {
		otel.SetTracerProvider(previousProvider)
		otel.SetTextMapPropagator(previousPropagator)
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Errorf("shutdown tracer provider: %v", err)
		}
	})

	return recorder
}

func testWorkerSpanAttributes(span sdktrace.ReadOnlySpan) map[attribute.Key]attribute.Value {
	attrs := make(map[attribute.Key]attribute.Value, len(span.Attributes()))
	for _, attr := range span.Attributes() {
		attrs[attr.Key] = attr.Value
	}
	return attrs
}

func TestHandleSpanSuccess(t *testing.T) {
	recorder := installWorkerTraceRecorder(t)

	repo := newFakeRepository()
	current := emailNotification()
	repo.notifications[current.ID] = current
	repo.templates["welcome"] = notification.Template{
		Slug:    "welcome",
		Subject: "Hello {{.name}}",
		Body:    "Hi {{.name}}",
	}

	sender := &fakeEmailSender{result: email.Result{ProviderStatus: 250}}
	service := newTestService(t, repo, sender, nil, &fakePublisher{}, Config{})

	const traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	message := testMessage(notification.ChannelEmail, 3)
	outcome, err := service.Handle(context.Background(), testDelivery(t, message, traceparent))
	if err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if outcome != broker.Ack {
		t.Fatalf("Handle outcome = %v, want Ack", outcome)
	}

	spans := recorder.Ended()
	if len(spans) != 1 {
		t.Fatalf("ended spans = %d, want 1", len(spans))
	}
	span := spans[0]
	if span.Name() != "worker.deliver" {
		t.Errorf("span name = %q, want worker.deliver", span.Name())
	}
	if span.SpanKind() != trace.SpanKindConsumer {
		t.Errorf("span kind = %v, want consumer", span.SpanKind())
	}

	wantParent := trace.SpanContextFromContext(
		observability.ContextFromTraceparent(context.Background(), traceparent),
	)
	if span.Parent().TraceID() != wantParent.TraceID() {
		t.Errorf("parent trace ID = %s, want %s", span.Parent().TraceID(), wantParent.TraceID())
	}
	if span.Parent().SpanID() != wantParent.SpanID() {
		t.Errorf("parent span ID = %s, want %s", span.Parent().SpanID(), wantParent.SpanID())
	}

	attrs := testWorkerSpanAttributes(span)
	expected := map[attribute.Key]string{
		"messaging.system":           "rabbitmq",
		"messaging.operation":        "process",
		"messaging.destination.name": broker.DeliveryQueue(message.Channel),
		"messaging.message.id":       message.MessageID.String(),
		"notification.id":            message.NotificationID.String(),
		"delivery.channel":           string(message.Channel),
	}
	for key, want := range expected {
		if got := attrs[key].AsString(); got != want {
			t.Errorf("%s = %q, want %q", key, got, want)
		}
	}
	if got := attrs["delivery.attempt"].AsInt64(); got != int64(message.Attempt) {
		t.Errorf("delivery.attempt = %d, want %d", got, message.Attempt)
	}
	if span.Status().Code == codes.Error {
		t.Errorf("span status = %v, want non-error", span.Status())
	}
}

func TestHandleRetryTraceparentChildOfWorkerSpan(t *testing.T) {
	recorder := installWorkerTraceRecorder(t)

	repo := newFakeRepository()
	current := emailNotification()
	repo.notifications[current.ID] = current
	repo.templates["welcome"] = notification.Template{
		Slug:    "welcome",
		Subject: "Hello {{.name}}",
		Body:    "Hi {{.name}}",
	}

	sendErr := &email.SendError{Class: email.ClassTransient, Code: 451, Err: errors.New("try later")}
	sender := &fakeEmailSender{
		result: email.Result{ProviderStatus: 451},
		err:    sendErr,
	}
	publisher := &fakePublisher{}
	service := newTestService(t, repo, sender, nil, publisher, Config{})

	const traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	message := testMessage(notification.ChannelEmail, 3)
	if _, err := service.Handle(
		context.Background(),
		testDelivery(t, message, traceparent),
	); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if publisher.calls != 1 {
		t.Fatalf("publisher calls = %d, want 1", publisher.calls)
	}

	spans := recorder.Ended()
	if len(spans) != 1 {
		t.Fatalf("ended spans = %d, want 1", len(spans))
	}
	workerSpan := spans[0]
	if workerSpan.Name() != "worker.deliver" {
		t.Fatalf("span name = %q, want worker.deliver", workerSpan.Name())
	}

	publishedContext := observability.ContextFromTraceparent(context.Background(), publisher.last.traceparent)
	publishedParent := trace.SpanContextFromContext(publishedContext)
	if !publishedParent.IsValid() {
		t.Fatalf("retry traceparent = %q, want valid context", publisher.last.traceparent)
	}
	if publishedParent.TraceID() != workerSpan.SpanContext().TraceID() {
		t.Errorf("retry trace ID = %s, want %s",
			publishedParent.TraceID(), workerSpan.SpanContext().TraceID())
	}
	if publishedParent.SpanID() != workerSpan.SpanContext().SpanID() {
		t.Errorf("retry parent span ID = %s, want %s",
			publishedParent.SpanID(), workerSpan.SpanContext().SpanID())
	}
	if publisher.last.traceparent == traceparent {
		t.Error("retry traceparent was not replaced with worker span context")
	}

	// Без активного провайдера публикация сохраняет исходный traceparent.
	otel.SetTracerProvider(noop.NewTracerProvider())
	if _, err := service.Handle(
		context.Background(),
		testDelivery(t, message, traceparent),
	); err != nil {
		t.Fatalf("Handle without provider: %v", err)
	}
	if publisher.last.traceparent != traceparent {
		t.Errorf("fallback traceparent = %q, want %q", publisher.last.traceparent, traceparent)
	}
}
