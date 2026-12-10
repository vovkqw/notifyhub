package outbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/vovkqw/notifyhub/internal/broker"
	"github.com/vovkqw/notifyhub/internal/notification"
	"github.com/vovkqw/notifyhub/internal/observability"
)

type fakeRelayRepository struct {
	mu sync.Mutex

	events   []notification.OutboxEvent
	stats    Stats
	claimErr error
	statsErr error

	markPublishedErr error
	markFailedErr    error

	claimed            []notification.OutboxEvent
	claimRelayID       string
	claimLimit         int
	published          []notification.OutboxEvent
	failed             []fakeMarkFailedCall
	statsCalls         int
	markPublishedCalls int
}

type fakeMarkFailedCall struct {
	id          int64
	lastError   string
	availableAt time.Time
}

func (r *fakeRelayRepository) Claim(_ context.Context, relayID string, limit int) ([]notification.OutboxEvent, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.claimRelayID = relayID
	r.claimLimit = limit
	if r.claimErr != nil {
		return nil, r.claimErr
	}

	events := make([]notification.OutboxEvent, len(r.events))
	copy(events, r.events)
	r.claimed = append(r.claimed, events...)
	r.events = nil

	return events, nil
}

func (r *fakeRelayRepository) MarkPublished(_ context.Context, event notification.OutboxEvent) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.markPublishedCalls++
	r.published = append(r.published, event)

	return r.markPublishedErr
}

func (r *fakeRelayRepository) MarkFailed(_ context.Context, id int64, lastError string, availableAt time.Time) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.failed = append(r.failed, fakeMarkFailedCall{
		id:          id,
		lastError:   lastError,
		availableAt: availableAt,
	})

	return r.markFailedErr
}

func (r *fakeRelayRepository) Stats(_ context.Context) (Stats, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.statsCalls++

	return r.stats, r.statsErr
}

type fakePublisher struct {
	mu sync.Mutex

	err   error
	calls []fakePublishCall
}

type fakePublishCall struct {
	exchange   string
	routingKey string
	publishing amqp091.Publishing
}

func (p *fakePublisher) Publish(_ context.Context, exchange, routingKey string, publishing amqp091.Publishing) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.calls = append(p.calls, fakePublishCall{
		exchange:   exchange,
		routingKey: routingKey,
		publishing: publishing,
	})

	return p.err
}

type testEnvelope struct {
	broker.Message
	Delay     string `json:"delay,omitempty"`
	LastError string `json:"last_error,omitempty"`
}

func TestNewRelayValidation(t *testing.T) {
	repo := &fakeRelayRepository{}
	publisher := &fakePublisher{}

	tests := []struct {
		name      string
		repo      Repository
		publisher Publisher
		cfg       RelayConfig
	}{
		{
			name:      "nil repository",
			publisher: publisher,
			cfg:       RelayConfig{RelayID: "relay"},
		},
		{
			name: "nil publisher",
			repo: repo,
			cfg:  RelayConfig{RelayID: "relay"},
		},
		{
			name:      "empty relay ID",
			repo:      repo,
			publisher: publisher,
			cfg:       RelayConfig{RelayID: " "},
		},
		{
			name:      "negative batch size",
			repo:      repo,
			publisher: publisher,
			cfg:       RelayConfig{RelayID: "relay", BatchSize: -1},
		},
		{
			name:      "negative poll interval",
			repo:      repo,
			publisher: publisher,
			cfg:       RelayConfig{RelayID: "relay", PollInterval: -time.Second},
		},
		{
			name:      "negative publish timeout",
			repo:      repo,
			publisher: publisher,
			cfg:       RelayConfig{RelayID: "relay", PublishTimeout: -time.Second},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := NewRelay(test.repo, test.publisher, test.cfg); err == nil {
				t.Fatal("NewRelay() error = nil, want validation error")
			}
		})
	}
}

func TestNewRelayDefaults(t *testing.T) {
	relay, err := NewRelay(&fakeRelayRepository{}, &fakePublisher{}, RelayConfig{RelayID: "relay"})
	if err != nil {
		t.Fatalf("NewRelay() error = %v", err)
	}

	if relay.batchSize != defaultRelayBatchSize {
		t.Errorf("batchSize = %d, want %d", relay.batchSize, defaultRelayBatchSize)
	}
	if relay.pollInterval != defaultRelayPollInterval {
		t.Errorf("pollInterval = %s, want %s", relay.pollInterval, defaultRelayPollInterval)
	}
	if relay.publishTimeout != defaultPublishTimeout {
		t.Errorf("publishTimeout = %s, want %s", relay.publishTimeout, defaultPublishTimeout)
	}
	if relay.statsInterval != defaultStatsInterval {
		t.Errorf("statsInterval = %s, want %s", relay.statsInterval, defaultStatsInterval)
	}
	if !relay.lastStats.IsZero() {
		t.Errorf("lastStats = %s, want zero", relay.lastStats)
	}
	if relay.markTimeout != defaultMarkTimeout {
		t.Errorf("markTimeout = %s, want %s", relay.markTimeout, defaultMarkTimeout)
	}
	if relay.backoffBase != defaultBackoffBase {
		t.Errorf("backoffBase = %s, want %s", relay.backoffBase, defaultBackoffBase)
	}
	if relay.backoffMax != defaultBackoffMax {
		t.Errorf("backoffMax = %s, want %s", relay.backoffMax, defaultBackoffMax)
	}
	if relay.jitter == nil {
		t.Error("jitter = nil, want default jitter")
	}
	if relay.now == nil {
		t.Error("now = nil, want clock")
	}
	if relay.logger == nil {
		t.Error("logger = nil, want default logger")
	}
}

func TestNewRelayKeepsCustomValues(t *testing.T) {
	logger := discardLogger()
	metrics := observability.NewMetrics()
	relay, err := NewRelay(&fakeRelayRepository{}, &fakePublisher{}, RelayConfig{
		RelayID:        "relay",
		BatchSize:      7,
		PollInterval:   2 * time.Second,
		PublishTimeout: 3 * time.Second,
		Logger:         logger,
		Metrics:        metrics,
	})
	if err != nil {
		t.Fatalf("NewRelay() error = %v", err)
	}

	if relay.batchSize != 7 || relay.pollInterval != 2*time.Second || relay.publishTimeout != 3*time.Second {
		t.Errorf("custom config not preserved: %+v", relay)
	}
	if relay.logger != logger {
		t.Error("custom logger not preserved")
	}
	if relay.metrics != metrics {
		t.Error("custom metrics not preserved")
	}
}

func TestRelayRetryDelay(t *testing.T) {
	relay := &Relay{
		backoffBase: time.Second,
		backoffMax:  time.Minute,
		jitter:      func() time.Duration { return 0 },
	}

	tests := []struct {
		attempts int
		want     time.Duration
	}{
		{attempts: 1, want: 2 * time.Second},
		{attempts: 2, want: 4 * time.Second},
		{attempts: 4, want: 16 * time.Second},
		{attempts: 6, want: time.Minute},
		{attempts: 20, want: time.Minute},
	}

	for _, test := range tests {
		if got := relay.retryDelay(test.attempts); got != test.want {
			t.Errorf("retryDelay(%d) = %s, want %s", test.attempts, got, test.want)
		}
	}

	relay.jitter = func() time.Duration { return 250 * time.Millisecond }
	if got, want := relay.retryDelay(1), 2250*time.Millisecond; got != want {
		t.Errorf("retryDelay(1) with jitter = %s, want %s", got, want)
	}

	relay.jitter = defaultJitter
	for i := 0; i < 1000; i++ {
		jitter := relay.jitter()
		if jitter < 0 || jitter > defaultJitterMax {
			t.Fatalf("default jitter = %s, want range [0, %s]", jitter, defaultJitterMax)
		}
	}
}

func TestNewRelayID(t *testing.T) {
	hostname, err := os.Hostname()
	if err != nil {
		t.Fatalf("os.Hostname() error = %v", err)
	}

	first, err := NewRelayID()
	if err != nil {
		t.Fatalf("NewRelayID() error = %v", err)
	}
	second, err := NewRelayID()
	if err != nil {
		t.Fatalf("NewRelayID() error = %v", err)
	}

	if !strings.Contains(first, hostname) {
		t.Errorf("NewRelayID() = %q, want hostname %q", first, hostname)
	}
	if !strings.Contains(first, strconv.Itoa(os.Getpid())) {
		t.Errorf("NewRelayID() = %q, want pid %d", first, os.Getpid())
	}
	if len(first) < 36 {
		t.Fatalf("NewRelayID() = %q, want uuid suffix", first)
	}
	if _, err := uuid.Parse(first[len(first)-36:]); err != nil {
		t.Errorf("NewRelayID() uuid suffix = %q, parse error = %v", first[len(first)-36:], err)
	}
	if first == second {
		t.Errorf("NewRelayID() returned duplicate IDs %q", first)
	}
}

func TestRouteEvent(t *testing.T) {
	message := broker.Message{
		Version:        broker.MessageVersion,
		MessageID:      uuid.New(),
		NotificationID: uuid.New(),
		Channel:        notification.ChannelEmail,
		Attempt:        2,
	}

	tests := []struct {
		name         string
		eventType    string
		envelope     testEnvelope
		wantExchange string
		wantKey      string
		wantErr      bool
	}{
		{
			name:         "delivery",
			eventType:    eventTypeDelivery,
			envelope:     testEnvelope{Message: message},
			wantExchange: broker.ExchangeDelivery,
			wantKey:      "email",
		},
		{
			name:         "retry",
			eventType:    eventTypeRetry,
			envelope:     testEnvelope{Message: message, Delay: "5s"},
			wantExchange: broker.ExchangeRetry,
			wantKey:      "retry.email.5s",
		},
		{
			name:         "dlq",
			eventType:    eventTypeDLQ,
			envelope:     testEnvelope{Message: message, LastError: "boom"},
			wantExchange: broker.ExchangeDLX,
			wantKey:      "email",
		},

		{
			name:      "retry without delay",
			eventType: eventTypeRetry,
			envelope:  testEnvelope{Message: message},
			wantErr:   true,
		},
		{
			name:      "unsupported event type",
			eventType: "unknown",
			envelope:  testEnvelope{Message: message},
			wantErr:   true,
		},
		{
			name:      "invalid channel",
			eventType: eventTypeDelivery,
			envelope: testEnvelope{Message: broker.Message{
				Channel: notification.Channel("sms"),
			}},
			wantErr: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			payload, err := json.Marshal(test.envelope)
			if err != nil {
				t.Fatalf("json.Marshal() error = %v", err)
			}
			event := notification.OutboxEvent{EventType: test.eventType, Payload: payload}

			route, err := routeEvent(event)
			if test.wantErr {
				if err == nil {
					t.Fatal("routeEvent() error = nil, want error")
				}
				return
			}
			if err != nil {
				t.Fatalf("routeEvent() error = %v", err)
			}
			if route.exchange != test.wantExchange {
				t.Errorf("exchange = %q, want %q", route.exchange, test.wantExchange)
			}
			if route.routingKey != test.wantKey {
				t.Errorf("routing key = %q, want %q", route.routingKey, test.wantKey)
			}
			if route.lastError != test.envelope.LastError {
				t.Errorf("last error = %q, want %q", route.lastError, test.envelope.LastError)
			}
		})
	}
}

func TestRouteEventInvalidPayload(t *testing.T) {
	event := notification.OutboxEvent{
		EventType: eventTypeDelivery,
		Payload:   json.RawMessage(`{"v":`),
	}

	if _, err := routeEvent(event); err == nil {
		t.Fatal("routeEvent() error = nil, want payload decode error")
	}
}

func TestRouteEventNumericDelay(t *testing.T) {
	message := broker.Message{
		Version:        broker.MessageVersion,
		MessageID:      uuid.New(),
		NotificationID: uuid.New(),
		Channel:        notification.ChannelWebhook,
		Attempt:        2,
	}
	payload, err := json.Marshal(struct {
		broker.Message
		Delay int64 `json:"delay"`
	}{
		Message: message,
		Delay:   int64(5 * time.Second),
	})
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}

	route, err := routeEvent(notification.OutboxEvent{
		EventType: eventTypeRetry,
		Payload:   payload,
	})
	if err != nil {
		t.Fatalf("routeEvent() error = %v", err)
	}
	if want := "retry.webhook.5s"; route.routingKey != want {
		t.Errorf("routing key = %q, want %q", route.routingKey, want)
	}
}

func TestRelayRunOncePublishesEvent(t *testing.T) {
	repo := &fakeRelayRepository{
		stats: Stats{Pending: 3, OldestAge: 1500 * time.Millisecond},
	}
	publisher := &fakePublisher{}
	relay := newTestRelay(t, repo, publisher)
	relay.now = func() time.Time { return time.Unix(1000, 0).UTC() }
	relay.jitter = func() time.Duration { return 0 }

	messageID := uuid.New()
	notificationID := uuid.New()
	message := broker.Message{
		Version:        broker.MessageVersion,
		MessageID:      messageID,
		NotificationID: notificationID,
		Channel:        notification.ChannelEmail,
		Attempt:        1,
	}
	payload, err := json.Marshal(testEnvelope{Message: message, LastError: "previous"})
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}
	event := notification.OutboxEvent{
		ID:            42,
		MessageID:     messageID,
		AggregateType: "notification",
		AggregateID:   notificationID,
		EventType:     eventTypeDelivery,
		Payload:       payload,
		TraceParent:   pointer("00-trace-parent"),
	}
	repo.events = []notification.OutboxEvent{event}

	result, err := relay.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}
	if result != (BatchResult{Claimed: 1, Published: 1, Failed: 0}) {
		t.Errorf("RunOnce() result = %+v, want claimed/published 1", result)
	}
	if repo.claimRelayID != "relay-test" {
		t.Errorf("Claim() relay ID = %q, want %q", repo.claimRelayID, "relay-test")
	}
	if repo.claimLimit != defaultRelayBatchSize {
		t.Errorf("Claim() limit = %d, want %d", repo.claimLimit, defaultRelayBatchSize)
	}
	if len(publisher.calls) != 1 {
		t.Fatalf("Publish() calls = %d, want 1", len(publisher.calls))
	}

	call := publisher.calls[0]
	if call.exchange != broker.ExchangeDelivery || call.routingKey != "email" {
		t.Errorf("published to %q/%q, want %q/email", call.exchange, call.routingKey, broker.ExchangeDelivery)
	}
	if !bytes.Equal(call.publishing.Body, payload) {
		t.Error("Publish() body differs from event payload")
	}
	if call.publishing.ContentType != "application/json" {
		t.Errorf("ContentType = %q, want application/json", call.publishing.ContentType)
	}
	if call.publishing.MessageId != messageID.String() {
		t.Errorf("MessageId = %q, want %q", call.publishing.MessageId, messageID)
	}
	if got := call.publishing.Headers[broker.HeaderMessageID]; got != messageID.String() {
		t.Errorf("header %s = %v, want %s", broker.HeaderMessageID, got, messageID)
	}
	if got := call.publishing.Headers[broker.HeaderTraceparent]; got != "00-trace-parent" {
		t.Errorf("header %s = %v, want trace parent", broker.HeaderTraceparent, got)
	}
	if got := call.publishing.Headers[broker.HeaderLastError]; got != "previous" {
		t.Errorf("header %s = %v, want previous", broker.HeaderLastError, got)
	}
	if len(repo.published) != 1 || repo.published[0].ID != event.ID {
		t.Errorf("MarkPublished() calls = %+v, want event %d", repo.published, event.ID)
	}
	if len(repo.failed) != 0 {
		t.Errorf("MarkFailed() calls = %+v, want none", repo.failed)
	}
	if repo.statsCalls != 1 {
		t.Errorf("Stats() calls = %d, want 1", repo.statsCalls)
	}
}

func TestRelayProcessEventTracesPublish(t *testing.T) {
	recorder := setupRelayTracing(t)
	traceparent, parent := testParentSpanContext(t)

	repo := &fakeRelayRepository{}
	publisher := &fakePublisher{}
	relay := newTestRelay(t, repo, publisher)

	messageID := uuid.New()
	notificationID := uuid.New()
	email := "span-test@example.test"
	secret := "span-test-secret"
	payload, err := json.Marshal(map[string]any{
		"v":               broker.MessageVersion,
		"message_id":      messageID,
		"notification_id": notificationID,
		"channel":         notification.ChannelEmail,
		"attempt":         2,
		"email":           email,
		"secret":          secret,
	})
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}

	event := notification.OutboxEvent{
		ID:            42,
		MessageID:     messageID,
		AggregateType: "notification",
		AggregateID:   notificationID,
		EventType:     eventTypeDelivery,
		Payload:       payload,
		Attempts:      2,
		TraceParent:   pointer(traceparent),
	}
	repo.events = []notification.OutboxEvent{event}

	result, err := relay.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}
	if result != (BatchResult{Claimed: 1, Published: 1, Failed: 0}) {
		t.Errorf("RunOnce() result = %+v, want claimed/published 1", result)
	}

	spans := recorder.Ended()
	if len(spans) != 1 {
		t.Fatalf("recorded spans = %d, want 1", len(spans))
	}
	span := spans[0]
	if span.Name() != outboxPublishSpanName {
		t.Errorf("span name = %q, want %q", span.Name(), outboxPublishSpanName)
	}
	if span.SpanKind() != trace.SpanKindProducer {
		t.Errorf("span kind = %v, want %v", span.SpanKind(), trace.SpanKindProducer)
	}
	if got := span.InstrumentationScope().Name; got != outboxTracerName {
		t.Errorf("instrumentation scope = %q, want %q", got, outboxTracerName)
	}
	if got := span.Parent().TraceID(); got != parent.TraceID() {
		t.Errorf("parent trace ID = %s, want %s", got, parent.TraceID())
	}
	if got := span.Parent().SpanID(); got != parent.SpanID() {
		t.Errorf("parent span ID = %s, want %s", got, parent.SpanID())
	}
	if got := span.SpanContext().TraceID(); got != parent.TraceID() {
		t.Errorf("span trace ID = %s, want %s", got, parent.TraceID())
	}
	if got := span.SpanContext().SpanID(); got == parent.SpanID() {
		t.Errorf("span ID = %s, want a child span ID", got)
	}
	if status := span.Status(); status.Code != codes.Ok {
		t.Errorf("span status = %v, want %v", status.Code, codes.Ok)
	}

	attrs := make(map[string]attribute.Value, len(span.Attributes()))
	for _, attr := range span.Attributes() {
		attrs[string(attr.Key)] = attr.Value
	}

	wantStringAttrs := map[string]string{
		"messaging.system":                  "rabbitmq",
		"messaging.operation":               "publish",
		"outbox.event_type":                 eventTypeDelivery,
		"messaging.message.id":              messageID.String(),
		"notification.id":                   notificationID.String(),
		"messaging.destination.name":        broker.ExchangeDelivery,
		"messaging.destination.routing_key": string(notification.ChannelEmail),
		"delivery.channel":                  string(notification.ChannelEmail),
	}
	for key, want := range wantStringAttrs {
		value, ok := attrs[key]
		if !ok {
			t.Errorf("span attribute %q is missing", key)
			continue
		}
		if got := value.AsString(); got != want {
			t.Errorf("span attribute %q = %q, want %q", key, got, want)
		}
	}
	if value, ok := attrs["outbox.id"]; !ok {
		t.Error("span attribute outbox.id is missing")
	} else if got := value.AsInt64(); got != event.ID {
		t.Errorf("span attribute outbox.id = %d, want %d", got, event.ID)
	}
	if value, ok := attrs["delivery.attempt"]; !ok {
		t.Error("span attribute delivery.attempt is missing")
	} else if got := value.AsInt64(); got != int64(event.Attempts+1) {
		t.Errorf("span attribute delivery.attempt = %d, want %d", got, event.Attempts+1)
	}

	sensitiveValues := []string{email, secret, string(event.Payload)}
	for _, attr := range span.Attributes() {
		key := strings.ToLower(string(attr.Key))
		for _, forbidden := range []string{"email", "payload", "secret"} {
			if strings.Contains(key, forbidden) {
				t.Errorf("span attribute key %q looks sensitive", attr.Key)
			}
		}
		value := attr.Value.String()
		for _, sensitive := range sensitiveValues {
			if strings.Contains(value, sensitive) {
				t.Errorf("span attribute %q contains sensitive value %q", attr.Key, sensitive)
			}
		}
	}

	if len(publisher.calls) != 1 {
		t.Fatalf("Publish() calls = %d, want 1", len(publisher.calls))
	}
	headers := publisher.calls[0].publishing.Headers
	header, ok := headers[broker.HeaderTraceparent].(string)
	if !ok || header == "" {
		t.Fatalf("header %s = %v, want traceparent string", broker.HeaderTraceparent, headers[broker.HeaderTraceparent])
	}
	if header == traceparent {
		t.Error("published traceparent = parent, want child span context")
	}

	childCtx := otel.GetTextMapPropagator().Extract(
		context.Background(),
		propagation.MapCarrier{broker.HeaderTraceparent: header},
	)
	child := trace.SpanContextFromContext(childCtx)
	if !child.IsValid() {
		t.Fatalf("published traceparent %q is invalid", header)
	}
	if got := child.TraceID(); got != parent.TraceID() {
		t.Errorf("published trace ID = %s, want %s", got, parent.TraceID())
	}
	if got := child.SpanID(); got != span.SpanContext().SpanID() {
		t.Errorf("published span ID = %s, want %s", got, span.SpanContext().SpanID())
	}
	if got := child.SpanID(); got == parent.SpanID() {
		t.Errorf("published span ID = %s, want a child span ID", got)
	}
}

func TestRelayProcessEventPublishErrorSpanStatus(t *testing.T) {
	recorder := setupRelayTracing(t)
	traceparent, _ := testParentSpanContext(t)

	publishErr := errors.New("publisher is unavailable")
	repo := &fakeRelayRepository{}
	publisher := &fakePublisher{err: publishErr}
	relay := newTestRelay(t, repo, publisher)

	event := newDeliveryEvent(t, "email")
	event.TraceParent = pointer(traceparent)
	repo.events = []notification.OutboxEvent{event}

	result, err := relay.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}
	if result != (BatchResult{Claimed: 1, Published: 0, Failed: 1}) {
		t.Errorf("RunOnce() result = %+v, want claimed/failed 1", result)
	}
	if len(repo.failed) != 1 {
		t.Errorf("MarkFailed() calls = %d, want 1", len(repo.failed))
	}

	spans := recorder.Ended()
	if len(spans) != 1 {
		t.Fatalf("recorded spans = %d, want 1", len(spans))
	}
	span := spans[0]
	if span.Name() != outboxPublishSpanName {
		t.Errorf("span name = %q, want %q", span.Name(), outboxPublishSpanName)
	}
	status := span.Status()
	if status.Code != codes.Error {
		t.Errorf("span status = %v, want %v", status.Code, codes.Error)
	}
	if status.Description != publishErr.Error() {
		t.Errorf("span status description = %q, want %q", status.Description, publishErr.Error())
	}
}

func TestRelayProcessEventRouteErrorSpanStatus(t *testing.T) {
	recorder := setupRelayTracing(t)
	traceparent, _ := testParentSpanContext(t)

	repo := &fakeRelayRepository{}
	relay := newTestRelay(t, repo, &fakePublisher{})

	event := newDeliveryEvent(t, "email")
	event.EventType = "unknown"
	event.TraceParent = pointer(traceparent)
	repo.events = []notification.OutboxEvent{event}

	result, err := relay.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}
	if result != (BatchResult{Claimed: 1, Published: 0, Failed: 1}) {
		t.Errorf("RunOnce() result = %+v, want claimed/failed 1", result)
	}

	spans := recorder.Ended()
	if len(spans) != 1 {
		t.Fatalf("recorded spans = %d, want 1", len(spans))
	}
	span := spans[0]
	if span.Name() != outboxPublishSpanName {
		t.Errorf("span name = %q, want %q", span.Name(), outboxPublishSpanName)
	}
	status := span.Status()
	if status.Code != codes.Error {
		t.Errorf("span status = %v, want %v", status.Code, codes.Error)
	}
	if status.Description == "" {
		t.Error("span status description is empty, want route error")
	}
	for _, attr := range span.Attributes() {
		if attr.Key == "messaging.destination.name" {
			t.Errorf("route error span has attribute %q", attr.Key)
		}
	}
}

func TestRelayRunOnceMarksFailedWithBackoff(t *testing.T) {
	repo := &fakeRelayRepository{}
	publisher := &fakePublisher{err: errors.New(strings.Repeat("x", 600))}
	relay := newTestRelay(t, repo, publisher)

	fixedNow := time.Unix(1_700_000_000, 0).UTC()
	relay.now = func() time.Time { return fixedNow }
	relay.jitter = func() time.Duration { return 250 * time.Millisecond }

	event := newDeliveryEvent(t, "email")
	event.Attempts = 1 // post-failure count = 2 -> 4s backoff
	repo.events = []notification.OutboxEvent{event}

	result, err := relay.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}
	if result != (BatchResult{Claimed: 1, Published: 0, Failed: 1}) {
		t.Errorf("RunOnce() result = %+v, want claimed/failed 1", result)
	}
	if len(repo.published) != 0 {
		t.Errorf("MarkPublished() calls = %+v, want none", repo.published)
	}
	if len(repo.failed) != 1 {
		t.Fatalf("MarkFailed() calls = %d, want 1", len(repo.failed))
	}

	failed := repo.failed[0]
	if failed.id != event.ID {
		t.Errorf("MarkFailed() id = %d, want %d", failed.id, event.ID)
	}
	if len(failed.lastError) != maxLastErrorLength {
		t.Errorf("last error length = %d, want %d", len(failed.lastError), maxLastErrorLength)
	}
	if want := fixedNow.Add(4250 * time.Millisecond); !failed.availableAt.Equal(want) {
		t.Errorf("availableAt = %s, want %s", failed.availableAt, want)
	}
}

func TestRelayRunOnceContinuesAfterMarkPublishedError(t *testing.T) {
	repo := &fakeRelayRepository{markPublishedErr: errors.New("database is down")}
	publisher := &fakePublisher{}
	relay := newTestRelay(t, repo, publisher)

	repo.events = []notification.OutboxEvent{
		newDeliveryEvent(t, "email"),
		newDeliveryEvent(t, "webhook"),
	}

	result, err := relay.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce() error = %v, want nil per-event error", err)
	}
	if result.Published != 2 || result.Failed != 0 {
		t.Errorf("RunOnce() result = %+v, want 2 published", result)
	}
	if len(publisher.calls) != 2 {
		t.Errorf("Publish() calls = %d, want 2", len(publisher.calls))
	}
	if repo.markPublishedCalls != 2 {
		t.Errorf("MarkPublished() calls = %d, want 2", repo.markPublishedCalls)
	}
}

func TestRelayRunOnceReturnsStatsError(t *testing.T) {
	repo := &fakeRelayRepository{statsErr: errors.New("stats failed")}
	relay := newTestRelay(t, repo, &fakePublisher{})

	result, err := relay.RunOnce(context.Background())
	if err == nil {
		t.Fatal("RunOnce() error = nil, want stats error")
	}
	if result.Claimed != 0 {
		t.Errorf("RunOnce() result = %+v, want empty batch", result)
	}
}

func TestRelayRunStopsOnCancel(t *testing.T) {
	repo := &fakeRelayRepository{}
	relay := newTestRelay(t, repo, &fakePublisher{})
	relay.pollInterval = time.Hour

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- relay.Run(ctx)
	}()

	deadline := time.Now().Add(time.Second)
	for {
		repo.mu.Lock()
		calls := repo.statsCalls
		repo.mu.Unlock()
		if calls > 0 {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatal("Run() did not poll the repository")
		}
		time.Sleep(time.Millisecond)
	}

	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Errorf("Run() error = %v, want nil", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run() did not stop after context cancellation")
	}
}

func TestRelayRunOnceUpdatesMetrics(t *testing.T) {
	repo := &fakeRelayRepository{stats: Stats{Pending: 7, OldestAge: 1500 * time.Millisecond}}
	relay := newTestRelay(t, repo, &fakePublisher{})
	repo.events = []notification.OutboxEvent{newDeliveryEvent(t, "email")}

	if _, err := relay.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}

	families := gatherMetricFamilies(t, relay.metrics.Registry())
	if got := gaugeValue(t, families, "notifyhub_outbox_pending"); got != 7 {
		t.Errorf("notifyhub_outbox_pending = %v, want 7", got)
	}
	if got := gaugeValue(t, families, "notifyhub_outbox_oldest_age_seconds"); got != 1.5 {
		t.Errorf("notifyhub_outbox_oldest_age_seconds = %v, want 1.5", got)
	}
	if got := counterValue(t, families, "notifyhub_outbox_published_total", "result", "success"); got != 1 {
		t.Errorf("notifyhub_outbox_published_total{result=success} = %v, want 1", got)
	}
}

func TestRelayRunOnceCountsPublishError(t *testing.T) {
	repo := &fakeRelayRepository{}
	relay := newTestRelay(t, repo, &fakePublisher{err: errors.New("publish failed")})
	repo.events = []notification.OutboxEvent{newDeliveryEvent(t, "email")}

	if _, err := relay.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}

	families := gatherMetricFamilies(t, relay.metrics.Registry())
	if got := counterValue(t, families, "notifyhub_outbox_published_total", "result", "error"); got != 1 {
		t.Errorf("notifyhub_outbox_published_total{result=error} = %v, want 1", got)
	}
}

func TestRelayStatsThrottle(t *testing.T) {
	repo := &fakeRelayRepository{stats: Stats{Pending: 3, OldestAge: time.Second}}
	relay := newTestRelay(t, repo, &fakePublisher{})

	now := time.Unix(10_000, 0).UTC()
	relay.now = func() time.Time { return now }

	if _, err := relay.RunOnce(context.Background()); err != nil {
		t.Fatalf("first RunOnce() error = %v", err)
	}
	if repo.statsCalls != 1 {
		t.Fatalf("Stats() calls = %d, want 1", repo.statsCalls)
	}

	now = now.Add(4 * time.Second)
	if _, err := relay.RunOnce(context.Background()); err != nil {
		t.Fatalf("second RunOnce() error = %v", err)
	}
	if repo.statsCalls != 1 {
		t.Errorf("Stats() calls within interval = %d, want 1", repo.statsCalls)
	}

	now = now.Add(time.Second)
	repo.stats = Stats{Pending: 9, OldestAge: 2 * time.Second}
	if _, err := relay.RunOnce(context.Background()); err != nil {
		t.Fatalf("third RunOnce() error = %v", err)
	}
	if repo.statsCalls != 2 {
		t.Errorf("Stats() calls after interval = %d, want 2", repo.statsCalls)
	}

	families := gatherMetricFamilies(t, relay.metrics.Registry())
	if got := gaugeValue(t, families, "notifyhub_outbox_pending"); got != 9 {
		t.Errorf("notifyhub_outbox_pending after refresh = %v, want 9", got)
	}
}

func TestRelayStatsErrorDoesNotStartThrottle(t *testing.T) {
	repo := &fakeRelayRepository{statsErr: errors.New("stats failed")}
	relay := newTestRelay(t, repo, &fakePublisher{})

	now := time.Unix(20_000, 0).UTC()
	relay.now = func() time.Time { return now }

	if _, err := relay.RunOnce(context.Background()); err == nil {
		t.Fatal("first RunOnce() error = nil, want stats error")
	}
	if repo.statsCalls != 1 {
		t.Fatalf("Stats() calls = %d, want 1", repo.statsCalls)
	}

	repo.statsErr = nil
	if _, err := relay.RunOnce(context.Background()); err != nil {
		t.Fatalf("second RunOnce() error = %v, want nil", err)
	}
	if repo.statsCalls != 2 {
		t.Errorf("Stats() calls after error = %d, want 2", repo.statsCalls)
	}
}

func TestRelayNilMetricsSafe(t *testing.T) {
	repo := &fakeRelayRepository{stats: Stats{Pending: 1}}
	relay, err := NewRelay(repo, &fakePublisher{}, RelayConfig{
		RelayID: "relay-test",
		Logger:  discardLogger(),
	})
	if err != nil {
		t.Fatalf("NewRelay() error = %v", err)
	}
	repo.events = []notification.OutboxEvent{newDeliveryEvent(t, "email")}

	if _, err := relay.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}
}

func setupRelayTracing(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()

	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
		sdktrace.WithSpanProcessor(recorder),
	)

	previousProvider := otel.GetTracerProvider()
	previousPropagator := otel.GetTextMapPropagator()
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))
	t.Cleanup(func() {
		otel.SetTracerProvider(previousProvider)
		otel.SetTextMapPropagator(previousPropagator)
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Errorf("Shutdown() error = %v", err)
		}
	})

	return recorder
}

func testParentSpanContext(t *testing.T) (string, trace.SpanContext) {
	t.Helper()

	traceID, err := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	if err != nil {
		t.Fatalf("TraceIDFromHex() error = %v", err)
	}
	spanID, err := trace.SpanIDFromHex("00f067aa0ba902b7")
	if err != nil {
		t.Fatalf("SpanIDFromHex() error = %v", err)
	}

	parent := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(context.Background(), parent)
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	traceparent := carrier[broker.HeaderTraceparent]
	if traceparent == "" {
		t.Fatal("injected traceparent is empty")
	}

	return traceparent, parent
}

func newTestRelay(t *testing.T, repo Repository, publisher Publisher) *Relay {
	t.Helper()

	relay, err := NewRelay(repo, publisher, RelayConfig{
		RelayID: "relay-test",
		Logger:  discardLogger(),
		Metrics: observability.NewMetrics(),
	})
	if err != nil {
		t.Fatalf("NewRelay() error = %v", err)
	}

	return relay
}

func newDeliveryEvent(t *testing.T, channel notification.Channel) notification.OutboxEvent {
	t.Helper()

	messageID := uuid.New()
	notificationID := uuid.New()
	message := broker.Message{
		Version:        broker.MessageVersion,
		MessageID:      messageID,
		NotificationID: notificationID,
		Channel:        channel,
		Attempt:        1,
	}
	payload, err := json.Marshal(testEnvelope{Message: message})
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}

	return notification.OutboxEvent{
		ID:            int64(len(messageID)),
		MessageID:     messageID,
		AggregateType: "notification",
		AggregateID:   notificationID,
		EventType:     eventTypeDelivery,
		Payload:       payload,
	}
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func pointer(value string) *string {
	return &value
}

func gatherMetricFamilies(t *testing.T, gatherer prometheus.Gatherer) map[string]*dto.MetricFamily {
	t.Helper()

	families, err := gatherer.Gather()
	if err != nil {
		t.Fatalf("Gather() error = %v", err)
	}

	result := make(map[string]*dto.MetricFamily, len(families))
	for _, family := range families {
		result[family.GetName()] = family
	}

	return result
}

func gaugeValue(t *testing.T, families map[string]*dto.MetricFamily, name string) float64 {
	t.Helper()

	family, ok := families[name]
	if !ok || len(family.GetMetric()) == 0 {
		t.Fatalf("metric %q not found", name)
	}

	return family.GetMetric()[0].GetGauge().GetValue()
}

func counterValue(
	t *testing.T,
	families map[string]*dto.MetricFamily,
	name, labelName, labelValue string,
) float64 {
	t.Helper()

	family, ok := families[name]
	if !ok {
		t.Fatalf("metric %q not found", name)
	}

	for _, metric := range family.GetMetric() {
		for _, label := range metric.GetLabel() {
			if label.GetName() == labelName && label.GetValue() == labelValue {
				return metric.GetCounter().GetValue()
			}
		}
	}

	t.Fatalf("metric %q with %s=%q not found", name, labelName, labelValue)

	return 0
}
