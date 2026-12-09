//go:build integration

package notification

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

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

	previous := otel.GetTextMapPropagator()
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() { otel.SetTextMapPropagator(previous) })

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

	outbox := readOutbox(t, pool, notification.ID)
	want := fmt.Sprintf("00-%s-%s-01", traceID, spanID)
	if !outbox.TraceParent.Valid || outbox.TraceParent.String != want {
		t.Errorf("trace_parent = %v, want %q", outbox.TraceParent.String, want)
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

func integrationKey() string {
	return "it-" + uuid.NewString()
}

func integrationEmail() string {
	return "it-" + uuid.NewString() + "@example.test"
}
