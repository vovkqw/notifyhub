//go:build integration

package notification

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/vovkqw/notifyhub/internal/observability"
	"github.com/vovkqw/notifyhub/internal/store"
)

func TestCreateIntegrationSuccess(t *testing.T) {
	pool, _, service := setupIntegration(t)
	ctx := context.Background()
	key := integrationKey()
	email := integrationEmail()

	notification, err := service.Create(ctx, CreateInput{
		IdempotencyKey: key,
		Email:          &email,
		TemplateSlug:   "welcome",
		Data:           map[string]any{"name": "Ada", "meta": map[string]any{"b": 2, "a": 1}},
	})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	t.Cleanup(func() { cleanupCreate(t, pool, key, notification.ID) })

	if notification.ID == uuid.Nil {
		t.Error("notification ID is nil")
	}
	if notification.Channel != ChannelEmail {
		t.Errorf("channel = %q, want %q", notification.Channel, ChannelEmail)
	}
	if notification.Status != StatusPending {
		t.Errorf("status = %q, want %q", notification.Status, StatusPending)
	}
	if notification.Email == nil || *notification.Email != email {
		t.Errorf("email = %v, want %q", notification.Email, email)
	}
	if notification.TemplateSlug == nil || *notification.TemplateSlug != "welcome" {
		t.Errorf("template = %v, want welcome", notification.TemplateSlug)
	}
	if notification.WebhookEndpointID != nil {
		t.Errorf("endpoint = %v, want nil", notification.WebhookEndpointID)
	}
	if notification.Attempts != 0 {
		t.Errorf("attempts = %d, want 0", notification.Attempts)
	}
	if notification.CreatedAt.IsZero() || notification.UpdatedAt.IsZero() {
		t.Error("created_at or updated_at is zero")
	}

	var payload map[string]any
	if err := json.Unmarshal(notification.Payload, &payload); err != nil {
		t.Fatalf("unmarshal notification payload: %v", err)
	}
	if payload["name"] != "Ada" {
		t.Errorf("payload name = %v, want Ada", payload["name"])
	}

	assertCount(t, pool, 1, `SELECT count(*) FROM notifications WHERE id = $1::uuid`, notification.ID.String())
	assertCount(t, pool, 1, `SELECT count(*) FROM idempotency_keys WHERE key = $1`, key)
	assertCount(t, pool, 1, `SELECT count(*) FROM outbox WHERE aggregate_id = $1::uuid`, notification.ID.String())

	outbox := readOutbox(t, pool, notification.ID)
	if outbox.EventType != "delivery" {
		t.Errorf("outbox event_type = %q, want delivery", outbox.EventType)
	}
	if outbox.AggregateType != "notification" {
		t.Errorf("outbox aggregate_type = %q, want notification", outbox.AggregateType)
	}
	if !outbox.AvailableAt.Equal(notification.ScheduledAt) {
		t.Errorf("outbox available_at = %s, notification scheduled_at = %s", outbox.AvailableAt, notification.ScheduledAt)
	}
	if outbox.PublishedAt.Valid {
		t.Errorf("outbox published_at = %s, want NULL", outbox.PublishedAt.Time)
	}
	if outbox.TraceParent.Valid {
		t.Errorf("outbox trace_parent = %q, want NULL", outbox.TraceParent.String)
	}

	var event struct {
		Version        int    `json:"v"`
		MessageID      string `json:"message_id"`
		NotificationID string `json:"notification_id"`
		Channel        string `json:"channel"`
		Attempt        int    `json:"attempt"`
	}
	if err := json.Unmarshal(outbox.Payload, &event); err != nil {
		t.Fatalf("unmarshal outbox payload: %v", err)
	}
	if event.Version != 1 {
		t.Errorf("outbox payload v = %d, want 1", event.Version)
	}
	if event.MessageID != uuid.UUID(outbox.MessageID.Bytes).String() {
		t.Errorf("outbox payload message_id = %q, want %s", event.MessageID, uuid.UUID(outbox.MessageID.Bytes))
	}
	if event.NotificationID != notification.ID.String() {
		t.Errorf("outbox payload notification_id = %q, want %s", event.NotificationID, notification.ID)
	}
	if event.Channel != string(ChannelEmail) {
		t.Errorf("outbox payload channel = %q, want %q", event.Channel, ChannelEmail)
	}
	if event.Attempt != 1 {
		t.Errorf("outbox payload attempt = %d, want 1", event.Attempt)
	}
}

func TestCreateIntegrationRepeatReturnsExisting(t *testing.T) {
	pool, _, service := setupIntegration(t)
	ctx := context.Background()
	key := integrationKey()
	email := integrationEmail()

	input := CreateInput{
		IdempotencyKey: key,
		Email:          &email,
		TemplateSlug:   "welcome",
		Data:           map[string]any{"name": "Ada"},
	}

	first, err := service.Create(ctx, input)
	if err != nil {
		t.Fatalf("first Create() error = %v", err)
	}
	t.Cleanup(func() { cleanupCreate(t, pool, key, first.ID) })

	second, err := service.Create(ctx, input)
	if err != nil {
		t.Fatalf("second Create() error = %v", err)
	}

	if second.ID != first.ID {
		t.Errorf("second ID = %s, want %s", second.ID, first.ID)
	}
	if !second.CreatedAt.Equal(first.CreatedAt) {
		t.Errorf("second created_at = %s, want %s", second.CreatedAt, first.CreatedAt)
	}

	assertCount(t, pool, 1, `SELECT count(*) FROM notifications WHERE id = $1::uuid`, first.ID.String())
	assertCount(t, pool, 1, `SELECT count(*) FROM idempotency_keys WHERE key = $1`, key)
	assertCount(t, pool, 1, `SELECT count(*) FROM outbox WHERE aggregate_id = $1::uuid`, first.ID.String())
}

func TestCreateIntegrationConflict(t *testing.T) {
	pool, _, service := setupIntegration(t)
	ctx := context.Background()
	key := integrationKey()
	email := integrationEmail()

	first, err := service.Create(ctx, CreateInput{
		IdempotencyKey: key,
		Email:          &email,
		TemplateSlug:   "welcome",
		Data:           map[string]any{"name": "Ada"},
	})
	if err != nil {
		t.Fatalf("first Create() error = %v", err)
	}
	t.Cleanup(func() { cleanupCreate(t, pool, key, first.ID) })

	_, err = service.Create(ctx, CreateInput{
		IdempotencyKey: key,
		Email:          &email,
		TemplateSlug:   "welcome",
		Data:           map[string]any{"name": "Grace"},
	})
	if !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("second Create() error = %v, want ErrIdempotencyConflict", err)
	}

	assertCount(t, pool, 1, `SELECT count(*) FROM notifications WHERE id = $1::uuid`, first.ID.String())
	assertCount(t, pool, 1, `SELECT count(*) FROM idempotency_keys WHERE key = $1`, key)
	assertCount(t, pool, 1, `SELECT count(*) FROM outbox WHERE aggregate_id = $1::uuid`, first.ID.String())
}

func TestCreateIntegrationMetrics(t *testing.T) {
	pool, st, _ := setupIntegration(t)
	ctx := context.Background()
	metrics := observability.NewMetrics()
	service := NewService(st, WithMetrics(metrics))

	key := integrationKey()
	email := integrationEmail()
	input := CreateInput{
		IdempotencyKey: key,
		Email:          &email,
		TemplateSlug:   "welcome",
		Data:           map[string]any{"name": "Ada"},
	}

	created, err := service.Create(ctx, input)
	if err != nil {
		t.Fatalf("first Create() error = %v", err)
	}
	t.Cleanup(func() { cleanupCreate(t, pool, key, created.ID) })

	assertIntegrationCounter(t, metrics.Registry(), "notifyhub_idempotency_requests_total",
		map[string]string{"result": "miss"}, 1)
	assertIntegrationCounter(t, metrics.Registry(), "notifyhub_notifications_created_total",
		map[string]string{"channel": string(ChannelEmail), "status": string(StatusPending)}, 1)

	if _, err := service.Create(ctx, input); err != nil {
		t.Fatalf("second Create() error = %v", err)
	}
	assertIntegrationCounter(t, metrics.Registry(), "notifyhub_idempotency_requests_total",
		map[string]string{"result": "hit"}, 1)
	assertIntegrationCounter(t, metrics.Registry(), "notifyhub_notifications_created_total",
		map[string]string{"channel": string(ChannelEmail), "status": string(StatusPending)}, 1)

	conflict := input
	conflict.Data = map[string]any{"name": "Grace"}
	if _, err := service.Create(ctx, conflict); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("conflict Create() error = %v, want ErrIdempotencyConflict", err)
	}
	assertIntegrationCounter(t, metrics.Registry(), "notifyhub_idempotency_requests_total",
		map[string]string{"result": "conflict"}, 1)
	assertIntegrationCounter(t, metrics.Registry(), "notifyhub_notifications_created_total",
		map[string]string{"channel": string(ChannelEmail), "status": string(StatusPending)}, 1)

	endpointID := createTestEndpoint(t, pool, st.Queries(), true)
	webhookKey := integrationKey()
	webhookNotification, err := service.Create(ctx, CreateInput{
		IdempotencyKey:    webhookKey,
		WebhookEndpointID: &endpointID,
	})
	if err != nil {
		t.Fatalf("webhook Create() error = %v", err)
	}
	t.Cleanup(func() { cleanupCreate(t, pool, webhookKey, webhookNotification.ID) })

	assertIntegrationCounter(t, metrics.Registry(), "notifyhub_notifications_created_total",
		map[string]string{"channel": string(ChannelWebhook), "status": string(StatusPending)}, 1)
	assertIntegrationCounter(t, metrics.Registry(), "notifyhub_idempotency_requests_total",
		map[string]string{"result": "miss"}, 2)

	scheduledKey := integrationKey()
	scheduledEmail := integrationEmail()
	scheduledAt := time.Now().UTC().Add(time.Hour).Truncate(time.Microsecond)
	scheduledNotification, err := service.Create(ctx, CreateInput{
		IdempotencyKey: scheduledKey,
		Email:          &scheduledEmail,
		TemplateSlug:   "welcome",
		ScheduledAt:    &scheduledAt,
	})
	if err != nil {
		t.Fatalf("scheduled Create() error = %v", err)
	}
	t.Cleanup(func() { cleanupCreate(t, pool, scheduledKey, scheduledNotification.ID) })

	assertIntegrationCounter(t, metrics.Registry(), "notifyhub_notifications_created_total",
		map[string]string{"channel": string(ChannelEmail), "status": string(StatusScheduled)}, 1)
}

func TestCreateIntegrationScheduled(t *testing.T) {
	pool, _, service := setupIntegration(t)
	ctx := context.Background()
	key := integrationKey()
	email := integrationEmail()

	fixedNow := time.Now().UTC().Truncate(time.Microsecond)
	service.now = func() time.Time { return fixedNow }
	scheduledAt := fixedNow.Add(10 * time.Minute).Truncate(time.Microsecond)

	notification, err := service.Create(ctx, CreateInput{
		IdempotencyKey: key,
		Email:          &email,
		TemplateSlug:   "welcome",
		ScheduledAt:    &scheduledAt,
	})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	t.Cleanup(func() { cleanupCreate(t, pool, key, notification.ID) })

	if notification.Status != StatusScheduled {
		t.Errorf("status = %q, want %q", notification.Status, StatusScheduled)
	}
	if !notification.ScheduledAt.Equal(scheduledAt) {
		t.Errorf("scheduled_at = %s, want %s", notification.ScheduledAt, scheduledAt)
	}

	outbox := readOutbox(t, pool, notification.ID)
	if !outbox.AvailableAt.Equal(scheduledAt) {
		t.Errorf("outbox available_at = %s, want %s", outbox.AvailableAt, scheduledAt)
	}
	if outbox.PublishedAt.Valid {
		t.Errorf("outbox published_at = %s, want NULL", outbox.PublishedAt.Time)
	}

	assertCount(t, pool, 0,
		`SELECT count(*) FROM outbox WHERE aggregate_id = $1::uuid AND published_at IS NULL AND available_at <= now()`,
		notification.ID.String(),
	)
}

func TestCreateIntegrationPayloadTooLarge(t *testing.T) {
	pool, _, service := setupIntegration(t)
	ctx := context.Background()
	key := integrationKey()
	email := integrationEmail()

	_, err := service.Create(ctx, CreateInput{
		IdempotencyKey: key,
		Email:          &email,
		TemplateSlug:   "welcome",
		Data:           map[string]any{"blob": strings.Repeat("x", maxPayloadBytes+1)},
	})
	if !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("Create() error = %v, want ErrInvalidArgument", err)
	}
	t.Cleanup(func() { cleanupCreate(t, pool, key) })

	assertCount(t, pool, 0, `SELECT count(*) FROM idempotency_keys WHERE key = $1`, key)
	assertCount(t, pool, 0, `SELECT count(*) FROM notifications WHERE email = $1`, email)
}

func TestCreateIntegrationMissingTemplate(t *testing.T) {
	pool, _, service := setupIntegration(t)
	ctx := context.Background()
	key := integrationKey()
	email := integrationEmail()

	_, err := service.Create(ctx, CreateInput{
		IdempotencyKey: key,
		Email:          &email,
		TemplateSlug:   "missing-" + uuid.NewString(),
	})
	if !errors.Is(err, ErrTemplateNotFound) {
		t.Fatalf("Create() error = %v, want ErrTemplateNotFound", err)
	}
	t.Cleanup(func() { cleanupCreate(t, pool, key) })

	assertCount(t, pool, 0, `SELECT count(*) FROM idempotency_keys WHERE key = $1`, key)
	assertCount(t, pool, 0, `SELECT count(*) FROM notifications WHERE email = $1`, email)
}

func TestCreateIntegrationWebhookEndpoints(t *testing.T) {
	pool, st, service := setupIntegration(t)
	ctx := context.Background()

	t.Run("missing", func(t *testing.T) {
		key := integrationKey()
		endpointID := uuid.New()

		_, err := service.Create(ctx, CreateInput{
			IdempotencyKey:    key,
			WebhookEndpointID: &endpointID,
		})
		if !errors.Is(err, ErrEndpointNotFound) {
			t.Fatalf("Create() error = %v, want ErrEndpointNotFound", err)
		}
		t.Cleanup(func() { cleanupCreate(t, pool, key) })

		assertCount(t, pool, 0, `SELECT count(*) FROM idempotency_keys WHERE key = $1`, key)
	})

	t.Run("disabled", func(t *testing.T) {
		key := integrationKey()
		endpointID := createTestEndpoint(t, pool, st.Queries(), false)

		_, err := service.Create(ctx, CreateInput{
			IdempotencyKey:    key,
			WebhookEndpointID: &endpointID,
		})
		if !errors.Is(err, ErrEndpointDisabled) {
			t.Fatalf("Create() error = %v, want ErrEndpointDisabled", err)
		}
		t.Cleanup(func() { cleanupCreate(t, pool, key) })

		assertCount(t, pool, 0, `SELECT count(*) FROM idempotency_keys WHERE key = $1`, key)
		assertCount(t, pool, 0, `SELECT count(*) FROM notifications WHERE webhook_endpoint_id = $1::uuid`, endpointID.String())
	})

	t.Run("enabled", func(t *testing.T) {
		key := integrationKey()
		endpointID := createTestEndpoint(t, pool, st.Queries(), true)

		notification, err := service.Create(ctx, CreateInput{
			IdempotencyKey:    key,
			WebhookEndpointID: &endpointID,
			Data:              map[string]any{"event": "created"},
		})
		if err != nil {
			t.Fatalf("Create() error = %v", err)
		}
		t.Cleanup(func() { cleanupCreate(t, pool, key, notification.ID) })

		if notification.Channel != ChannelWebhook {
			t.Errorf("channel = %q, want %q", notification.Channel, ChannelWebhook)
		}
		if notification.WebhookEndpointID == nil || *notification.WebhookEndpointID != endpointID {
			t.Errorf("endpoint = %v, want %s", notification.WebhookEndpointID, endpointID)
		}
		if notification.Email != nil {
			t.Errorf("email = %v, want nil", notification.Email)
		}
		if notification.TemplateSlug != nil {
			t.Errorf("template = %v, want nil", notification.TemplateSlug)
		}
		assertCount(t, pool, 1, `SELECT count(*) FROM outbox WHERE aggregate_id = $1::uuid`, notification.ID.String())
	})
}

func TestCreateIntegrationTraceParent(t *testing.T) {
	pool, _, service := setupIntegration(t)
	key := integrationKey()
	email := integrationEmail()

	previousProvider := otel.GetTracerProvider()
	previousPropagator := otel.GetTextMapPropagator()
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
		sdktrace.WithSpanProcessor(recorder),
	)
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(previousProvider)
		otel.SetTextMapPropagator(previousPropagator)
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Errorf("shutdown tracer provider: %v", err)
		}
	})

	traceID, err := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	if err != nil {
		t.Fatalf("parse trace ID: %v", err)
	}
	spanID, err := trace.SpanIDFromHex("00f067aa0ba902b7")
	if err != nil {
		t.Fatalf("parse span ID: %v", err)
	}
	spanContext := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(context.Background(), spanContext)

	notification, err := service.Create(ctx, CreateInput{
		IdempotencyKey: key,
		Email:          &email,
		TemplateSlug:   "welcome",
	})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	t.Cleanup(func() { cleanupCreate(t, pool, key, notification.ID) })

	var createSpans []sdktrace.ReadOnlySpan
	for _, ended := range recorder.Ended() {
		if ended.Name() == "notification.create" {
			createSpans = append(createSpans, ended)
		}
	}
	if len(createSpans) != 1 {
		t.Fatalf("notification.create spans = %d, want 1", len(createSpans))
	}
	createSpan := createSpans[0]

	parent := createSpan.Parent()
	if parent.TraceID() != traceID {
		t.Errorf("create span parent trace ID = %s, want %s", parent.TraceID(), traceID)
	}
	if parent.SpanID() != spanID {
		t.Errorf("create span parent span ID = %s, want %s", parent.SpanID(), spanID)
	}

	attributes := make(map[string]string, len(createSpan.Attributes()))
	for _, attr := range createSpan.Attributes() {
		attributes[string(attr.Key)] = attr.Value.AsString()
	}
	if got := attributes["notification.channel"]; got != string(ChannelEmail) {
		t.Errorf("notification.channel = %q, want %q", got, ChannelEmail)
	}
	if got := attributes["notification.id"]; got != notification.ID.String() {
		t.Errorf("notification.id = %q, want %s", got, notification.ID)
	}

	outbox := readOutbox(t, pool, notification.ID)
	if !outbox.TraceParent.Valid {
		t.Fatal("outbox trace_parent is NULL")
	}

	outboxContext := propagation.TraceContext{}.Extract(context.Background(), propagation.MapCarrier{
		"traceparent": outbox.TraceParent.String,
	})
	outboxSpanContext := trace.SpanContextFromContext(outboxContext)
	if !outboxSpanContext.IsValid() {
		t.Fatalf("outbox trace_parent is invalid: %q", outbox.TraceParent.String)
	}
	if outboxSpanContext.TraceID() != traceID {
		t.Errorf("outbox trace ID = %s, want %s", outboxSpanContext.TraceID(), traceID)
	}
	if outboxSpanContext.SpanID() != createSpan.SpanContext().SpanID() {
		t.Errorf(
			"outbox span ID = %s, want create span ID %s",
			outboxSpanContext.SpanID(),
			createSpan.SpanContext().SpanID(),
		)
	}
	if outboxSpanContext.SpanID() == spanID {
		t.Errorf("outbox span ID = incoming span ID %s, want child of notification.create", spanID)
	}
}

func TestCreateIntegrationConcurrent(t *testing.T) {
	pool, _, service := setupIntegration(t)
	ctx := context.Background()
	key := integrationKey()
	email := integrationEmail()

	input := CreateInput{
		IdempotencyKey: key,
		Email:          &email,
		TemplateSlug:   "welcome",
		Data:           map[string]any{"name": "Ada"},
	}

	const callers = 2

	type result struct {
		notification Notification
		err          error
	}

	results := make(chan result, callers)

	var wg sync.WaitGroup

	wg.Add(callers)
	for range callers {
		go func() {
			defer wg.Done()

			n, err := service.Create(ctx, input)
			results <- result{notification: n, err: err}
		}()
	}

	wg.Wait()
	close(results)

	var notificationID uuid.UUID
	for res := range results {
		if res.err != nil {
			t.Fatalf("concurrent Create() error = %v", res.err)
		}
		if notificationID == uuid.Nil {
			notificationID = res.notification.ID
			continue
		}
		if res.notification.ID != notificationID {
			t.Errorf("concurrent IDs differ: %s vs %s", res.notification.ID, notificationID)
		}
	}

	if notificationID == uuid.Nil {
		t.Fatal("no notification ID returned")
	}
	t.Cleanup(func() { cleanupCreate(t, pool, key, notificationID) })

	assertCount(t, pool, 1, `SELECT count(*) FROM notifications WHERE id = $1::uuid`, notificationID.String())
	assertCount(t, pool, 1, `SELECT count(*) FROM idempotency_keys WHERE key = $1`, key)
	assertCount(t, pool, 1, `SELECT count(*) FROM outbox WHERE aggregate_id = $1::uuid`, notificationID.String())
}

type outboxRow struct {
	MessageID     pgtype.UUID
	AggregateType string
	EventType     string
	Payload       []byte
	TraceParent   pgtype.Text
	AvailableAt   time.Time
	PublishedAt   pgtype.Timestamptz
}

func setupIntegration(t *testing.T) (*pgxpool.Pool, *store.Store, *Service) {
	t.Helper()

	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL is not set; skipping integration test")
	}

	ctx := context.Background()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("create pool: %v", err)
	}
	t.Cleanup(pool.Close)

	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("ping database: %v", err)
	}

	st := store.NewStore(pool)

	return pool, st, NewService(st)
}

func readOutbox(t *testing.T, pool *pgxpool.Pool, notificationID uuid.UUID) outboxRow {
	t.Helper()

	var row outboxRow
	err := pool.QueryRow(context.Background(), `
		SELECT message_id, aggregate_type, event_type, payload, trace_parent, available_at, published_at
		FROM outbox
		WHERE aggregate_id = $1::uuid
	`, notificationID.String()).Scan(
		&row.MessageID,
		&row.AggregateType,
		&row.EventType,
		&row.Payload,
		&row.TraceParent,
		&row.AvailableAt,
		&row.PublishedAt,
	)
	if err != nil {
		t.Fatalf("read outbox row: %v", err)
	}

	return row
}

func createTestEndpoint(t *testing.T, pool *pgxpool.Pool, q *store.Queries, enabled bool) uuid.UUID {
	t.Helper()

	ctx := context.Background()

	row, err := q.CreateWebhookEndpoint(ctx, store.CreateWebhookEndpointParams{
		Url:              "https://example.test/hooks/" + uuid.NewString(),
		SecretNonce:      make([]byte, 12),
		SecretCiphertext: []byte("ciphertext"),
	})
	if err != nil {
		t.Fatalf("create webhook endpoint: %v", err)
	}
	if !row.ID.Valid {
		t.Fatal("created webhook endpoint has invalid ID")
	}

	endpointID := uuid.UUID(row.ID.Bytes)

	if !enabled {
		if _, err := q.DisableWebhookEndpoint(ctx, row.ID); err != nil {
			t.Fatalf("disable webhook endpoint: %v", err)
		}
	}

	t.Cleanup(func() {
		if _, err := pool.Exec(context.Background(), `DELETE FROM webhook_endpoints WHERE id = $1::uuid`, endpointID.String()); err != nil {
			t.Errorf("delete webhook endpoint: %v", err)
		}
	})

	return endpointID
}

func cleanupCreate(t *testing.T, pool *pgxpool.Pool, key string, notificationIDs ...uuid.UUID) {
	t.Helper()

	ctx := context.Background()

	for _, id := range notificationIDs {
		if _, err := pool.Exec(ctx, `DELETE FROM outbox WHERE aggregate_id = $1::uuid`, id.String()); err != nil {
			t.Errorf("delete outbox rows for %s: %v", id, err)
		}
	}

	if _, err := pool.Exec(ctx, `DELETE FROM idempotency_keys WHERE key = $1`, key); err != nil {
		t.Errorf("delete idempotency key %q: %v", key, err)
	}

	for _, id := range notificationIDs {
		if _, err := pool.Exec(ctx, `DELETE FROM notifications WHERE id = $1::uuid`, id.String()); err != nil {
			t.Errorf("delete notification %s: %v", id, err)
		}
	}
}

func assertCount(t *testing.T, pool *pgxpool.Pool, want int, query string, args ...any) {
	t.Helper()

	var got int
	if err := pool.QueryRow(context.Background(), query, args...).Scan(&got); err != nil {
		t.Fatalf("count query failed: %v", err)
	}
	if got != want {
		t.Errorf("count = %d, want %d", got, want)
	}
}

func assertIntegrationCounter(
	t *testing.T,
	registry *prometheus.Registry,
	name string,
	labels map[string]string,
	want float64,
) {
	t.Helper()

	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.GetMetric() {
			if !integrationLabelsEqual(metric.GetLabel(), labels) {
				continue
			}
			if got := metric.GetCounter().GetValue(); got != want {
				t.Errorf("metric %q%v = %v, want %v", name, labels, got, want)
			}
			return
		}
	}
	t.Fatalf("metric %q with labels %v not found", name, labels)
}

func integrationLabelsEqual(pairs []*dto.LabelPair, want map[string]string) bool {
	if len(pairs) != len(want) {
		return false
	}
	for _, pair := range pairs {
		value, ok := want[pair.GetName()]
		if !ok || value != pair.GetValue() {
			return false
		}
	}
	return true
}

func integrationKey() string {
	return "it-" + uuid.NewString()
}

func integrationEmail() string {
	return "it-" + uuid.NewString() + "@example.test"
}

func TestGetIntegrationReturnsAttemptsOrdered(t *testing.T) {
	pool, st, service := setupIntegration(t)
	ctx := context.Background()

	notificationID := createIntegrationNotification(t, pool, st.Queries(), integrationNotificationSpec{
		status:  StatusRetrying,
		channel: ChannelEmail,
		email:   integrationEmail(),
	})
	q := st.Queries()

	started := time.Now().UTC().Truncate(time.Microsecond)
	finished := started.Add(150 * time.Millisecond)

	// Вставляем вторую попытку раньше первой, чтобы проверить ORDER BY attempt_no.
	if _, err := q.CreateNotificationAttempt(ctx, store.CreateNotificationAttemptParams{
		NotificationID: pgtype.UUID{Bytes: notificationID, Valid: true},
		AttemptNo:      2,
		Outcome:        string(OutcomeTransientError),
		ProviderStatus: pgtype.Int4{Int32: 503, Valid: true},
		Error:          pgtype.Text{String: "upstream unavailable", Valid: true},
		DurationMs:     pgtype.Int4{Int32: 42, Valid: true},
		StartedAt:      pgtype.Timestamptz{Time: started.Add(time.Second), Valid: true},
		FinishedAt:     pgtype.Timestamptz{Time: finished.Add(time.Second), Valid: true},
	}); err != nil {
		t.Fatalf("create attempt 2: %v", err)
	}
	if _, err := q.CreateNotificationAttempt(ctx, store.CreateNotificationAttemptParams{
		NotificationID: pgtype.UUID{Bytes: notificationID, Valid: true},
		AttemptNo:      1,
		Outcome:        string(OutcomeSuccess),
		ProviderStatus: pgtype.Int4{Int32: 200, Valid: true},
		DurationMs:     pgtype.Int4{Int32: 10, Valid: true},
		StartedAt:      pgtype.Timestamptz{Time: started, Valid: true},
		FinishedAt:     pgtype.Timestamptz{Time: finished, Valid: true},
	}); err != nil {
		t.Fatalf("create attempt 1: %v", err)
	}

	result, err := service.Get(ctx, notificationID)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}

	if result.Notification.ID != notificationID {
		t.Errorf("notification ID = %s, want %s", result.Notification.ID, notificationID)
	}
	if result.Notification.Status != StatusRetrying {
		t.Errorf("status = %q, want %q", result.Notification.Status, StatusRetrying)
	}
	if len(result.Attempts) != 2 {
		t.Fatalf("attempts length = %d, want 2", len(result.Attempts))
	}

	first := result.Attempts[0]
	if first.AttemptNo != 1 {
		t.Errorf("first attempt_no = %d, want 1", first.AttemptNo)
	}
	if first.Outcome != OutcomeSuccess {
		t.Errorf("first outcome = %q, want %q", first.Outcome, OutcomeSuccess)
	}
	if first.ProviderStatus == nil || *first.ProviderStatus != 200 {
		t.Errorf("first provider_status = %v, want 200", first.ProviderStatus)
	}
	if first.Error != nil {
		t.Errorf("first error = %q, want nil", *first.Error)
	}
	if first.DurationMS == nil || *first.DurationMS != 10 {
		t.Errorf("first duration_ms = %v, want 10", first.DurationMS)
	}
	if !first.StartedAt.Equal(started) {
		t.Errorf("first started_at = %s, want %s", first.StartedAt, started)
	}
	if first.FinishedAt == nil || !first.FinishedAt.Equal(finished) {
		t.Errorf("first finished_at = %v, want %s", first.FinishedAt, finished)
	}

	second := result.Attempts[1]
	if second.AttemptNo != 2 {
		t.Errorf("second attempt_no = %d, want 2", second.AttemptNo)
	}
	if second.Outcome != OutcomeTransientError {
		t.Errorf("second outcome = %q, want %q", second.Outcome, OutcomeTransientError)
	}
	if second.ProviderStatus == nil || *second.ProviderStatus != 503 {
		t.Errorf("second provider_status = %v, want 503", second.ProviderStatus)
	}
	if second.Error == nil || *second.Error != "upstream unavailable" {
		t.Errorf("second error = %v, want upstream unavailable", second.Error)
	}
	if second.DurationMS == nil || *second.DurationMS != 42 {
		t.Errorf("second duration_ms = %v, want 42", second.DurationMS)
	}

	if _, err := service.Get(ctx, uuid.New()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get(missing) error = %v, want ErrNotFound", err)
	}
}

func TestListIntegrationPaginationStable(t *testing.T) {
	pool, st, service := setupIntegration(t)
	ctx := context.Background()

	fixture := newIntegrationListFixture(t, pool, st, 25)
	status := fixture.status
	channel := fixture.channel

	page1, err := service.List(ctx, ListFilter{
		Status:   &status,
		Channel:  &channel,
		PageSize: 10,
	})
	if err != nil {
		t.Fatalf("List(page 1) error = %v", err)
	}
	assertListPageIDs(t, page1, fixture.ids[:10])
	if page1.NextPageToken == "" {
		t.Fatal("page 1 next_page_token is empty")
	}

	cursorAt, cursorID, err := decodeCursor(page1.NextPageToken)
	if err != nil {
		t.Fatalf("decode page 1 cursor: %v", err)
	}
	if !cursorAt.Equal(fixture.base.Add(-9 * time.Second)) {
		t.Errorf("page 1 cursor created_at = %s, want %s", cursorAt, fixture.base.Add(-9*time.Second))
	}
	if cursorID != fixture.ids[9] {
		t.Errorf("page 1 cursor id = %s, want %s", cursorID, fixture.ids[9])
	}

	// Новая строка новее первой страницы не должна попасть на следующие страницы.
	extraID := createIntegrationNotification(t, pool, st.Queries(), integrationNotificationSpec{
		status:     fixture.status,
		channel:    fixture.channel,
		email:      fixture.email,
		endpointID: fixture.endpointID,
		createdAt:  fixture.base.Add(time.Minute),
	})

	page2, err := service.List(ctx, ListFilter{
		Status:    &status,
		Channel:   &channel,
		PageToken: page1.NextPageToken,
		PageSize:  10,
	})
	if err != nil {
		t.Fatalf("List(page 2) error = %v", err)
	}
	assertListPageIDs(t, page2, fixture.ids[10:20])
	if page2.NextPageToken == "" {
		t.Fatal("page 2 next_page_token is empty")
	}

	page3, err := service.List(ctx, ListFilter{
		Status:    &status,
		Channel:   &channel,
		PageToken: page2.NextPageToken,
		PageSize:  10,
	})
	if err != nil {
		t.Fatalf("List(page 3) error = %v", err)
	}
	assertListPageIDs(t, page3, fixture.ids[20:])
	if page3.NextPageToken != "" {
		t.Errorf("page 3 next_page_token = %q, want empty", page3.NextPageToken)
	}

	seen := make(map[uuid.UUID]struct{}, 25)
	for _, page := range []ListResult{page1, page2, page3} {
		for _, item := range page.Notifications {
			if _, ok := seen[item.ID]; ok {
				t.Errorf("duplicate notification %s across pages", item.ID)
			}
			seen[item.ID] = struct{}{}
		}
	}
	if len(seen) != 25 {
		t.Errorf("unique notifications = %d, want 25", len(seen))
	}
	if _, ok := seen[extraID]; ok {
		t.Error("newer notification inserted between pages leaked into a later page")
	}
}

func TestListIntegrationDefaultsAndValidation(t *testing.T) {
	pool, st, service := setupIntegration(t)
	ctx := context.Background()

	fixture := newIntegrationListFixture(t, pool, st, 21)
	status := fixture.status
	channel := fixture.channel

	first, err := service.List(ctx, ListFilter{
		Status:  &status,
		Channel: &channel,
	})
	if err != nil {
		t.Fatalf("List() error = %v", err)
	}
	assertListPageIDs(t, first, fixture.ids[:20])
	if first.NextPageToken == "" {
		t.Fatal("default page next_page_token is empty")
	}

	second, err := service.List(ctx, ListFilter{
		Status:    &status,
		Channel:   &channel,
		PageToken: first.NextPageToken,
	})
	if err != nil {
		t.Fatalf("List(page 2) error = %v", err)
	}
	assertListPageIDs(t, second, fixture.ids[20:])
	if second.NextPageToken != "" {
		t.Errorf("page 2 next_page_token = %q, want empty", second.NextPageToken)
	}

	if _, err := service.List(ctx, ListFilter{PageSize: 101}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("List(page_size 101) error = %v, want ErrInvalidArgument", err)
	}
	if _, err := service.List(ctx, ListFilter{
		Status:    &status,
		Channel:   &channel,
		PageToken: "%%%not-base64%%%",
	}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("List(bad token) error = %v, want ErrInvalidArgument", err)
	}
}

func TestListIntegrationStatusAndChannelFilters(t *testing.T) {
	pool, st, service := setupIntegration(t)
	ctx := context.Background()

	base := time.Now().UTC().AddDate(100, 0, 0).Truncate(time.Microsecond)
	email := integrationEmail()

	pendingEmailID := createIntegrationNotification(t, pool, st.Queries(), integrationNotificationSpec{
		status:    StatusPending,
		channel:   ChannelEmail,
		email:     email,
		createdAt: base,
	})
	deliveredEmailID := createIntegrationNotification(t, pool, st.Queries(), integrationNotificationSpec{
		status:    StatusDelivered,
		channel:   ChannelEmail,
		email:     email,
		createdAt: base.Add(-time.Second),
	})
	endpointID := createTestEndpoint(t, pool, st.Queries(), true)
	pendingWebhookID := createIntegrationNotification(t, pool, st.Queries(), integrationNotificationSpec{
		status:     StatusPending,
		channel:    ChannelWebhook,
		endpointID: &endpointID,
		createdAt:  base.Add(-2 * time.Second),
	})

	pending := StatusPending
	emailChannel := ChannelEmail

	result, err := service.List(ctx, ListFilter{
		Status:   &pending,
		Channel:  &emailChannel,
		PageSize: 100,
	})
	if err != nil {
		t.Fatalf("List(pending email) error = %v", err)
	}
	for _, item := range result.Notifications {
		if item.Status != pending || item.Channel != emailChannel {
			t.Errorf("filtered item has status=%q channel=%q, want %q/%q", item.Status, item.Channel, pending, emailChannel)
		}
	}
	if !containsNotificationID(result.Notifications, pendingEmailID) {
		t.Error("pending email notification is missing from filtered list")
	}
	if containsNotificationID(result.Notifications, deliveredEmailID) {
		t.Error("delivered notification leaked into pending list")
	}
	if containsNotificationID(result.Notifications, pendingWebhookID) {
		t.Error("pending webhook notification leaked into email list")
	}

	result, err = service.List(ctx, ListFilter{Channel: &emailChannel, PageSize: 100})
	if err != nil {
		t.Fatalf("List(email) error = %v", err)
	}
	for _, item := range result.Notifications {
		if item.Channel != emailChannel {
			t.Errorf("channel = %q, want %q", item.Channel, emailChannel)
		}
	}
	if !containsNotificationID(result.Notifications, pendingEmailID) ||
		!containsNotificationID(result.Notifications, deliveredEmailID) {
		t.Error("email notifications are missing from channel-filtered list")
	}
	if containsNotificationID(result.Notifications, pendingWebhookID) {
		t.Error("webhook notification leaked into email channel list")
	}

	delivered := StatusDelivered
	result, err = service.List(ctx, ListFilter{Status: &delivered, PageSize: 100})
	if err != nil {
		t.Fatalf("List(delivered) error = %v", err)
	}
	for _, item := range result.Notifications {
		if item.Status != delivered {
			t.Errorf("status = %q, want %q", item.Status, delivered)
		}
	}
	if !containsNotificationID(result.Notifications, deliveredEmailID) {
		t.Error("delivered notification is missing from status-filtered list")
	}
	if containsNotificationID(result.Notifications, pendingEmailID) ||
		containsNotificationID(result.Notifications, pendingWebhookID) {
		t.Error("pending notification leaked into delivered list")
	}
}

func TestCancelIntegrationActiveStatuses(t *testing.T) {
	pool, st, service := setupIntegration(t)
	ctx := context.Background()

	for _, status := range []Status{StatusPending, StatusScheduled, StatusRetrying} {
		t.Run(string(status), func(t *testing.T) {
			notificationID := createIntegrationNotification(t, pool, st.Queries(), integrationNotificationSpec{
				status:  status,
				channel: ChannelEmail,
				email:   integrationEmail(),
			})
			q := st.Queries()

			started := time.Now().UTC().Truncate(time.Microsecond)
			if _, err := q.CreateNotificationAttempt(ctx, store.CreateNotificationAttemptParams{
				NotificationID: pgtype.UUID{Bytes: notificationID, Valid: true},
				AttemptNo:      1,
				Outcome:        string(OutcomeCanceled),
				StartedAt:      pgtype.Timestamptz{Time: started, Valid: true},
				FinishedAt:     pgtype.Timestamptz{Time: started, Valid: true},
			}); err != nil {
				t.Fatalf("create attempt: %v", err)
			}
			if _, err := q.CreateOutboxEvent(ctx, store.CreateOutboxEventParams{
				MessageID:     pgtype.UUID{Bytes: uuid.New(), Valid: true},
				AggregateType: "notification",
				AggregateID:   pgtype.UUID{Bytes: notificationID, Valid: true},
				EventType:     "delivery",
				Payload:       []byte(`{}`),
				AvailableAt:   pgtype.Timestamptz{Time: started, Valid: true},
			}); err != nil {
				t.Fatalf("create outbox event: %v", err)
			}

			canceled, err := service.Cancel(ctx, notificationID)
			if err != nil {
				t.Fatalf("Cancel() error = %v", err)
			}
			if canceled.ID != notificationID {
				t.Errorf("canceled ID = %s, want %s", canceled.ID, notificationID)
			}
			if canceled.Status != StatusCanceled {
				t.Errorf("status = %q, want %q", canceled.Status, StatusCanceled)
			}
			if canceled.CanceledAt == nil {
				t.Fatal("canceled_at is nil")
			}
			if canceled.Attempts != 0 {
				t.Errorf("attempts = %d, want 0", canceled.Attempts)
			}

			repeated, err := service.Cancel(ctx, notificationID)
			if err != nil {
				t.Fatalf("repeated Cancel() error = %v", err)
			}
			if repeated.ID != notificationID || repeated.Status != StatusCanceled {
				t.Errorf("repeated cancel = %s/%q, want %s/%q", repeated.ID, repeated.Status, notificationID, StatusCanceled)
			}
			if repeated.CanceledAt == nil || !repeated.CanceledAt.Equal(*canceled.CanceledAt) {
				t.Errorf("repeated canceled_at = %v, want %s", repeated.CanceledAt, canceled.CanceledAt)
			}

			assertCount(t, pool, 1, `SELECT count(*) FROM notifications WHERE id = $1::uuid`, notificationID.String())
			assertCount(t, pool, 1, `SELECT count(*) FROM notification_attempts WHERE notification_id = $1::uuid`, notificationID.String())
			assertCount(t, pool, 1, `SELECT count(*) FROM outbox WHERE aggregate_id = $1::uuid`, notificationID.String())

			var canceledAt *time.Time
			if err := pool.QueryRow(ctx,
				`SELECT canceled_at FROM notifications WHERE id = $1::uuid`,
				notificationID.String(),
			).Scan(&canceledAt); err != nil {
				t.Fatalf("read canceled_at: %v", err)
			}
			if canceledAt == nil {
				t.Error("stored canceled_at is NULL")
			}
		})
	}
}

func TestCancelIntegrationTerminalAndMissing(t *testing.T) {
	pool, st, service := setupIntegration(t)
	ctx := context.Background()

	for _, status := range []Status{StatusDelivered, StatusFailed, StatusDead} {
		t.Run(string(status), func(t *testing.T) {
			notificationID := createIntegrationNotification(t, pool, st.Queries(), integrationNotificationSpec{
				status:  status,
				channel: ChannelEmail,
				email:   integrationEmail(),
			})

			if _, err := service.Cancel(ctx, notificationID); !errors.Is(err, ErrInvalidState) {
				t.Fatalf("Cancel() error = %v, want ErrInvalidState", err)
			}

			var storedStatus string
			if err := pool.QueryRow(ctx,
				`SELECT status FROM notifications WHERE id = $1::uuid`,
				notificationID.String(),
			).Scan(&storedStatus); err != nil {
				t.Fatalf("read status: %v", err)
			}
			if storedStatus != string(status) {
				t.Errorf("stored status = %q, want %q", storedStatus, status)
			}
		})
	}

	if _, err := service.Cancel(ctx, uuid.New()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Cancel(missing) error = %v, want ErrNotFound", err)
	}
}

func TestCancelIntegrationConcurrent(t *testing.T) {
	pool, st, service := setupIntegration(t)
	ctx := context.Background()

	notificationID := createIntegrationNotification(t, pool, st.Queries(), integrationNotificationSpec{
		status:  StatusPending,
		channel: ChannelEmail,
		email:   integrationEmail(),
	})

	const callers = 2

	type result struct {
		notification Notification
		err          error
	}

	results := make(chan result, callers)
	start := make(chan struct{})

	var wg sync.WaitGroup

	wg.Add(callers)
	for range callers {
		go func() {
			defer wg.Done()
			<-start

			n, err := service.Cancel(ctx, notificationID)
			results <- result{notification: n, err: err}
		}()
	}

	close(start)
	wg.Wait()
	close(results)

	for res := range results {
		if res.err != nil {
			t.Fatalf("concurrent Cancel() error = %v", res.err)
		}
		if res.notification.ID != notificationID {
			t.Errorf("concurrent cancel ID = %s, want %s", res.notification.ID, notificationID)
		}
		if res.notification.Status != StatusCanceled {
			t.Errorf("concurrent cancel status = %q, want %q", res.notification.Status, StatusCanceled)
		}
	}

	assertCount(t, pool, 1, `SELECT count(*) FROM notifications WHERE id = $1::uuid`, notificationID.String())
	assertCount(t, pool, 1,
		`SELECT count(*) FROM notifications WHERE id = $1::uuid AND status = 'canceled'`,
		notificationID.String(),
	)
}

type integrationNotificationSpec struct {
	status     Status
	channel    Channel
	email      string
	endpointID *uuid.UUID
	createdAt  time.Time
}

func createIntegrationNotification(
	t *testing.T,
	pool *pgxpool.Pool,
	q *store.Queries,
	spec integrationNotificationSpec,
) uuid.UUID {
	t.Helper()

	ctx := context.Background()

	if spec.status == "" {
		spec.status = StatusPending
	}
	if spec.channel == "" {
		spec.channel = ChannelEmail
	}
	if spec.channel == ChannelEmail && spec.email == "" {
		spec.email = integrationEmail()
	}
	if spec.createdAt.IsZero() {
		spec.createdAt = time.Now().UTC().Truncate(time.Microsecond)
	}

	params := store.CreateNotificationParams{
		Channel:     string(spec.channel),
		Payload:     []byte(`{}`),
		Status:      string(spec.status),
		ScheduledAt: pgtype.Timestamptz{Time: spec.createdAt, Valid: true},
	}

	switch spec.channel {
	case ChannelWebhook:
		if spec.endpointID == nil {
			t.Fatal("webhook notification requires endpoint ID")
		}
		params.WebhookEndpointID = pgtype.UUID{Bytes: *spec.endpointID, Valid: true}
	default:
		params.Email = pgtype.Text{String: spec.email, Valid: true}
		params.TemplateSlug = pgtype.Text{String: "welcome", Valid: true}
	}

	row, err := q.CreateNotification(ctx, params)
	if err != nil {
		t.Fatalf("create notification: %v", err)
	}
	if !row.ID.Valid {
		t.Fatal("created notification has invalid ID")
	}

	id := uuid.UUID(row.ID.Bytes)
	if _, err := pool.Exec(ctx,
		`UPDATE notifications SET created_at = $2, updated_at = $2 WHERE id = $1::uuid`,
		id.String(),
		spec.createdAt,
	); err != nil {
		t.Fatalf("set notification created_at: %v", err)
	}

	t.Cleanup(func() { cleanupIntegrationNotifications(t, pool, id) })

	return id
}

type integrationListFixture struct {
	status     Status
	channel    Channel
	email      string
	endpointID *uuid.UUID
	base       time.Time
	ids        []uuid.UUID
}

func newIntegrationListFixture(
	t *testing.T,
	pool *pgxpool.Pool,
	st *store.Store,
	count int,
) integrationListFixture {
	t.Helper()

	fixture := integrationListFixture{
		base: time.Now().UTC().AddDate(100, 0, 0).Truncate(time.Microsecond),
		ids:  make([]uuid.UUID, 0, count),
	}
	fixture.status, fixture.channel = isolatedStatusChannel(t, pool)
	fixture.email = integrationEmail()

	if fixture.channel == ChannelWebhook {
		endpointID := createTestEndpoint(t, pool, st.Queries(), true)
		fixture.endpointID = &endpointID
	}

	for i := 0; i < count; i++ {
		id := createIntegrationNotification(t, pool, st.Queries(), integrationNotificationSpec{
			status:     fixture.status,
			channel:    fixture.channel,
			email:      fixture.email,
			endpointID: fixture.endpointID,
			createdAt:  fixture.base.Add(-time.Duration(i) * time.Second),
		})
		fixture.ids = append(fixture.ids, id)
	}

	return fixture
}

func isolatedStatusChannel(t *testing.T, pool *pgxpool.Pool) (Status, Channel) {
	t.Helper()

	ctx := context.Background()

	statuses := []Status{
		StatusDead,
		StatusFailed,
		StatusCanceled,
		StatusRetrying,
		StatusScheduled,
		StatusDelivered,
		StatusPending,
	}
	channels := []Channel{ChannelEmail, ChannelWebhook}

	for _, channel := range channels {
		for _, status := range statuses {
			var count int
			if err := pool.QueryRow(ctx,
				`SELECT count(*) FROM notifications WHERE status = $1 AND channel = $2`,
				string(status),
				string(channel),
			).Scan(&count); err != nil {
				t.Fatalf("count notifications for %q/%q: %v", status, channel, err)
			}
			if count == 0 {
				return status, channel
			}
		}
	}

	t.Fatal("no empty status/channel combination available for isolated list test")

	return "", ""
}

func cleanupIntegrationNotifications(t *testing.T, pool *pgxpool.Pool, ids ...uuid.UUID) {
	t.Helper()

	ctx := context.Background()

	for _, id := range ids {
		if _, err := pool.Exec(ctx, `DELETE FROM outbox WHERE aggregate_id = $1::uuid`, id.String()); err != nil {
			t.Errorf("delete outbox rows for %s: %v", id, err)
		}
	}
	for _, id := range ids {
		if _, err := pool.Exec(ctx, `DELETE FROM idempotency_keys WHERE notification_id = $1::uuid`, id.String()); err != nil {
			t.Errorf("delete idempotency keys for %s: %v", id, err)
		}
	}
	for _, id := range ids {
		if _, err := pool.Exec(ctx, `DELETE FROM notifications WHERE id = $1::uuid`, id.String()); err != nil {
			t.Errorf("delete notification %s: %v", id, err)
		}
	}
}

func assertListPageIDs(t *testing.T, page ListResult, want []uuid.UUID) {
	t.Helper()

	if len(page.Notifications) != len(want) {
		t.Fatalf("page length = %d, want %d", len(page.Notifications), len(want))
	}
	for i, item := range page.Notifications {
		if item.ID != want[i] {
			t.Errorf("notification[%d] = %s, want %s", i, item.ID, want[i])
		}
	}
}

func containsNotificationID(notifications []Notification, id uuid.UUID) bool {
	for _, item := range notifications {
		if item.ID == id {
			return true
		}
	}

	return false
}
