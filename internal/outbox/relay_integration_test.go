//go:build integration

package outbox_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	dto "github.com/prometheus/client_model/go"
	"github.com/rabbitmq/amqp091-go"

	"github.com/vovkqw/notifyhub/internal/broker"
	"github.com/vovkqw/notifyhub/internal/notification"
	"github.com/vovkqw/notifyhub/internal/observability"
	"github.com/vovkqw/notifyhub/internal/outbox"
	"github.com/vovkqw/notifyhub/internal/storage/postgres"
	"github.com/vovkqw/notifyhub/internal/store"
)

type outboxIntegration struct {
	pool  *pgxpool.Pool
	store *store.Store
	repo  *postgres.OutboxRepository
}

type publishCall struct {
	exchange   string
	routingKey string
	publishing amqp091.Publishing
}

// fakePublisher потокобезопасно записывает публикации и умеет блокировать первую.
type fakePublisher struct {
	mu sync.Mutex

	err        error
	blockFirst bool
	calls      []publishCall

	startedOnce sync.Once
	releaseOnce sync.Once
	started     chan struct{}
	release     chan struct{}
}

func newFakePublisher() *fakePublisher {
	return &fakePublisher{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func newBlockingPublisher() *fakePublisher {
	publisher := newFakePublisher()
	publisher.blockFirst = true

	return publisher
}

func (p *fakePublisher) Publish(ctx context.Context, exchange, routingKey string, publishing amqp091.Publishing) error {
	p.mu.Lock()
	index := len(p.calls)
	p.calls = append(p.calls, publishCall{
		exchange:   exchange,
		routingKey: routingKey,
		publishing: publishing,
	})
	err := p.err
	block := p.blockFirst && index == 0
	p.mu.Unlock()

	if block {
		p.startedOnce.Do(func() { close(p.started) })

		select {
		case <-p.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	return err
}

func (p *fakePublisher) setError(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.err = err
}

func (p *fakePublisher) snapshot() []publishCall {
	p.mu.Lock()
	defer p.mu.Unlock()

	out := make([]publishCall, len(p.calls))
	copy(out, p.calls)

	return out
}

func (p *fakePublisher) unblock() {
	p.releaseOnce.Do(func() { close(p.release) })
}

func (p *fakePublisher) waitStarted(t *testing.T) {
	t.Helper()

	select {
	case <-p.started:
	case <-time.After(5 * time.Second):
		t.Fatal("publisher did not start")
	}
}

type outboxState struct {
	PublishedAt *time.Time
	ClaimedAt   *time.Time
	ClaimedBy   *string
	Attempts    int32
	LastError   *string
	AvailableAt time.Time
}

func setupOutboxIntegration(t *testing.T) *outboxIntegration {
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

	return &outboxIntegration{
		pool:  pool,
		store: st,
		repo:  postgres.NewOutboxRepository(st),
	}
}

func newIntegrationRelay(
	t *testing.T,
	fixture *outboxIntegration,
	publisher outbox.Publisher,
	relayID string,
	batchSize int,
) *outbox.Relay {
	t.Helper()

	return newIntegrationRelayWithMetrics(
		t,
		fixture,
		publisher,
		relayID,
		batchSize,
		observability.NewMetrics(),
	)
}

func newIntegrationRelayWithMetrics(
	t *testing.T,
	fixture *outboxIntegration,
	publisher outbox.Publisher,
	relayID string,
	batchSize int,
	metrics *observability.Metrics,
) *outbox.Relay {
	t.Helper()

	relay, err := outbox.NewRelay(fixture.repo, publisher, outbox.RelayConfig{
		RelayID:        relayID,
		BatchSize:      batchSize,
		PollInterval:   10 * time.Millisecond,
		PublishTimeout: 5 * time.Second,
		Logger:         discardLogger(),
		Metrics:        metrics,
	})
	if err != nil {
		t.Fatalf("NewRelay() error = %v", err)
	}

	return relay
}

// createNotification создаёт уникальное email-уведомление с шаблоном welcome.
func createNotification(t *testing.T, fixture *outboxIntegration, status notification.Status) uuid.UUID {
	t.Helper()

	ctx := context.Background()
	email := "outbox-it-" + uuid.NewString() + "@example.test"

	row, err := fixture.store.Queries().CreateNotification(ctx, store.CreateNotificationParams{
		Channel:      string(notification.ChannelEmail),
		Email:        pgtype.Text{String: email, Valid: true},
		TemplateSlug: pgtype.Text{String: "welcome", Valid: true},
		Payload:      []byte(`{"name":"Outbox"}`),
		Status:       string(status),
		ScheduledAt:  pgtype.Timestamptz{Time: time.Now().UTC(), Valid: true},
	})
	if err != nil {
		t.Fatalf("create notification: %v", err)
	}
	if !row.ID.Valid {
		t.Fatal("created notification has invalid ID")
	}

	id := uuid.UUID(row.ID.Bytes)
	t.Cleanup(func() { cleanupNotification(t, fixture.pool, id) })

	return id
}

// createOutboxEvent создаёт delivery-событие с payload broker.Message.
func createOutboxEvent(
	t *testing.T,
	fixture *outboxIntegration,
	notificationID uuid.UUID,
	availableAt time.Time,
	traceParent string,
) notification.OutboxEvent {
	t.Helper()

	messageID := uuid.New()
	payload, err := json.Marshal(broker.Message{
		Version:        broker.MessageVersion,
		MessageID:      messageID,
		NotificationID: notificationID,
		Channel:        notification.ChannelEmail,
		Attempt:        1,
	})
	if err != nil {
		t.Fatalf("marshal outbox payload: %v", err)
	}

	params := store.CreateOutboxEventParams{
		MessageID:     pgtype.UUID{Bytes: messageID, Valid: true},
		AggregateType: "notification",
		AggregateID:   pgtype.UUID{Bytes: notificationID, Valid: true},
		EventType:     "delivery",
		Payload:       payload,
		AvailableAt:   pgtype.Timestamptz{Time: availableAt, Valid: true},
	}
	if traceParent != "" {
		params.TraceParent = pgtype.Text{String: traceParent, Valid: true}
	}

	row, err := fixture.store.Queries().CreateOutboxEvent(context.Background(), params)
	if err != nil {
		t.Fatalf("create outbox event: %v", err)
	}

	event := notification.OutboxEvent{
		ID:            row.ID,
		MessageID:     uuid.UUID(row.MessageID.Bytes),
		AggregateType: row.AggregateType,
		AggregateID:   uuid.UUID(row.AggregateID.Bytes),
		EventType:     row.EventType,
		Payload:       row.Payload,
		AvailableAt:   time.Time(row.AvailableAt.Time),
	}
	if row.TraceParent.Valid {
		event.TraceParent = &row.TraceParent.String
	}

	t.Cleanup(func() {
		mustExec(t, fixture.pool, `DELETE FROM outbox WHERE id = $1`, event.ID)
	})

	return event
}

func readOutboxState(t *testing.T, pool *pgxpool.Pool, id int64) outboxState {
	t.Helper()

	var row struct {
		PublishedAt pgtype.Timestamptz
		ClaimedAt   pgtype.Timestamptz
		ClaimedBy   pgtype.Text
		Attempts    int32
		LastError   pgtype.Text
		AvailableAt pgtype.Timestamptz
	}

	err := pool.QueryRow(context.Background(), `
		SELECT published_at, claimed_at, claimed_by, attempts, last_error, available_at
		FROM outbox
		WHERE id = $1
	`, id).Scan(
		&row.PublishedAt,
		&row.ClaimedAt,
		&row.ClaimedBy,
		&row.Attempts,
		&row.LastError,
		&row.AvailableAt,
	)
	if err != nil {
		t.Fatalf("read outbox state: %v", err)
	}

	state := outboxState{
		Attempts:    row.Attempts,
		AvailableAt: row.AvailableAt.Time,
	}
	if row.PublishedAt.Valid {
		state.PublishedAt = &row.PublishedAt.Time
	}
	if row.ClaimedAt.Valid {
		state.ClaimedAt = &row.ClaimedAt.Time
	}
	if row.ClaimedBy.Valid {
		state.ClaimedBy = &row.ClaimedBy.String
	}
	if row.LastError.Valid {
		state.LastError = &row.LastError.String
	}

	return state
}

func readNotificationStatus(t *testing.T, pool *pgxpool.Pool, id uuid.UUID) notification.Status {
	t.Helper()

	var status string
	if err := pool.QueryRow(context.Background(),
		`SELECT status FROM notifications WHERE id = $1::uuid`,
		id.String(),
	).Scan(&status); err != nil {
		t.Fatalf("read notification status: %v", err)
	}

	return notification.Status(status)
}

func mustExec(t *testing.T, pool *pgxpool.Pool, query string, args ...any) {
	t.Helper()

	if _, err := pool.Exec(context.Background(), query, args...); err != nil {
		t.Fatalf("exec query: %v", err)
	}
}

func cleanupNotification(t *testing.T, pool *pgxpool.Pool, id uuid.UUID) {
	t.Helper()

	ctx := context.Background()

	if _, err := pool.Exec(ctx, `DELETE FROM outbox WHERE aggregate_id = $1::uuid`, id.String()); err != nil {
		t.Errorf("delete outbox rows for %s: %v", id, err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM idempotency_keys WHERE notification_id = $1::uuid`, id.String()); err != nil {
		t.Errorf("delete idempotency keys for %s: %v", id, err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM notifications WHERE id = $1::uuid`, id.String()); err != nil {
		t.Errorf("delete notification %s: %v", id, err)
	}
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func uniqueRelayID(prefix string) string {
	return prefix + "-" + uuid.NewString()
}

func TestOutboxIntegrationRelaySuccessMapping(t *testing.T) {
	fixture := setupOutboxIntegration(t)
	ctx := context.Background()

	notificationID := createNotification(t, fixture, notification.StatusScheduled)
	traceParent := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	event := createOutboxEvent(t, fixture, notificationID, time.Now().Add(-time.Second), traceParent)

	publisher := newFakePublisher()
	relay := newIntegrationRelay(t, fixture, publisher, uniqueRelayID("success"), 10)

	result, err := relay.RunOnce(ctx)
	if err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}
	if result != (outbox.BatchResult{Claimed: 1, Published: 1, Failed: 0}) {
		t.Errorf("RunOnce() result = %+v, want claimed/published 1", result)
	}

	state := readOutboxState(t, fixture.pool, event.ID)
	if state.PublishedAt == nil {
		t.Error("published_at is NULL, want set")
	}
	if state.ClaimedAt != nil {
		t.Errorf("claimed_at = %s, want NULL", *state.ClaimedAt)
	}
	if state.ClaimedBy != nil {
		t.Errorf("claimed_by = %q, want NULL", *state.ClaimedBy)
	}

	if status := readNotificationStatus(t, fixture.pool, notificationID); status != notification.StatusPending {
		t.Errorf("notification status = %q, want %q", status, notification.StatusPending)
	}

	calls := publisher.snapshot()
	if len(calls) != 1 {
		t.Fatalf("publish calls = %d, want 1", len(calls))
	}

	call := calls[0]
	if call.exchange != broker.ExchangeDelivery {
		t.Errorf("exchange = %q, want %q", call.exchange, broker.ExchangeDelivery)
	}
	if call.routingKey != string(notification.ChannelEmail) {
		t.Errorf("routing key = %q, want %q", call.routingKey, notification.ChannelEmail)
	}
	if !bytes.Equal(call.publishing.Body, event.Payload) {
		t.Errorf("body = %s, want %s", call.publishing.Body, event.Payload)
	}
	if call.publishing.MessageId != event.MessageID.String() {
		t.Errorf("message ID = %q, want %q", call.publishing.MessageId, event.MessageID)
	}
	if got := call.publishing.Headers[broker.HeaderMessageID]; got != event.MessageID.String() {
		t.Errorf("header %s = %v, want %s", broker.HeaderMessageID, got, event.MessageID)
	}
	if got := call.publishing.Headers[broker.HeaderNotificationID]; got != notificationID.String() {
		t.Errorf("header %s = %v, want %s", broker.HeaderNotificationID, got, notificationID)
	}
	if got := call.publishing.Headers[broker.HeaderTraceparent]; got != traceParent {
		t.Errorf("header %s = %v, want %s", broker.HeaderTraceparent, got, traceParent)
	}
}

func TestOutboxIntegrationFailureBackoff(t *testing.T) {
	fixture := setupOutboxIntegration(t)
	ctx := context.Background()

	notificationID := createNotification(t, fixture, notification.StatusPending)
	event := createOutboxEvent(t, fixture, notificationID, time.Now().Add(-time.Second), "")

	publisher := newFakePublisher()
	publisher.setError(errors.New("publisher unavailable"))
	relay := newIntegrationRelay(t, fixture, publisher, uniqueRelayID("failure"), 10)

	startedAt := time.Now()

	result, err := relay.RunOnce(ctx)
	if err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}
	if result != (outbox.BatchResult{Claimed: 1, Published: 0, Failed: 1}) {
		t.Errorf("RunOnce() result = %+v, want claimed/failed 1", result)
	}

	state := readOutboxState(t, fixture.pool, event.ID)
	if state.PublishedAt != nil {
		t.Errorf("published_at = %s, want NULL", *state.PublishedAt)
	}
	if state.Attempts != 1 {
		t.Errorf("attempts = %d, want 1", state.Attempts)
	}
	if state.LastError == nil || strings.TrimSpace(*state.LastError) == "" {
		t.Error("last_error is empty, want publisher error")
	}
	if state.ClaimedAt != nil {
		t.Errorf("claimed_at = %s, want NULL", *state.ClaimedAt)
	}
	if state.ClaimedBy != nil {
		t.Errorf("claimed_by = %q, want NULL", *state.ClaimedBy)
	}

	lowerBound := startedAt.Add(time.Second)
	upperBound := time.Now().Add(5 * time.Second)
	if state.AvailableAt.Before(lowerBound) {
		t.Errorf("available_at = %s, want at least %s", state.AvailableAt, lowerBound)
	}
	if state.AvailableAt.After(upperBound) {
		t.Errorf("available_at = %s, want at most %s", state.AvailableAt, upperBound)
	}

	mustExec(t, fixture.pool,
		`UPDATE outbox SET available_at = now() - interval '1 second' WHERE id = $1`,
		event.ID,
	)
	publisher.setError(nil)

	result, err = relay.RunOnce(ctx)
	if err != nil {
		t.Fatalf("second RunOnce() error = %v", err)
	}
	if result != (outbox.BatchResult{Claimed: 1, Published: 1, Failed: 0}) {
		t.Errorf("second RunOnce() result = %+v, want claimed/published 1", result)
	}

	state = readOutboxState(t, fixture.pool, event.ID)
	if state.PublishedAt == nil {
		t.Error("published_at is NULL after retry, want set")
	}
	if state.Attempts != 1 {
		t.Errorf("attempts after retry = %d, want 1", state.Attempts)
	}
	if len(publisher.snapshot()) != 2 {
		t.Errorf("publish calls = %d, want 2", len(publisher.snapshot()))
	}
}

func TestOutboxIntegrationScheduledAvailability(t *testing.T) {
	fixture := setupOutboxIntegration(t)
	ctx := context.Background()

	notificationID := createNotification(t, fixture, notification.StatusScheduled)
	event := createOutboxEvent(t, fixture, notificationID, time.Now().Add(time.Hour), "")

	publisher := newFakePublisher()
	relay := newIntegrationRelay(t, fixture, publisher, uniqueRelayID("scheduled"), 10)

	result, err := relay.RunOnce(ctx)
	if err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}
	if result != (outbox.BatchResult{Claimed: 0, Published: 0, Failed: 0}) {
		t.Errorf("RunOnce() result = %+v, want empty batch", result)
	}
	if calls := publisher.snapshot(); len(calls) != 0 {
		t.Errorf("publish calls = %d, want 0", len(calls))
	}

	state := readOutboxState(t, fixture.pool, event.ID)
	if state.PublishedAt != nil {
		t.Errorf("published_at = %s, want NULL", *state.PublishedAt)
	}

	mustExec(t, fixture.pool,
		`UPDATE outbox SET available_at = now() - interval '1 second' WHERE id = $1`,
		event.ID,
	)

	result, err = relay.RunOnce(ctx)
	if err != nil {
		t.Fatalf("second RunOnce() error = %v", err)
	}
	if result != (outbox.BatchResult{Claimed: 1, Published: 1, Failed: 0}) {
		t.Errorf("second RunOnce() result = %+v, want claimed/published 1", result)
	}

	state = readOutboxState(t, fixture.pool, event.ID)
	if state.PublishedAt == nil {
		t.Error("published_at is NULL after due update, want set")
	}
	if calls := publisher.snapshot(); len(calls) != 1 {
		t.Errorf("publish calls = %d, want 1", len(calls))
	}
}

type batchOutcome struct {
	result outbox.BatchResult
	err    error
}

func runRelayAsync(ctx context.Context, relay *outbox.Relay) (<-chan batchOutcome, <-chan struct{}) {
	results := make(chan batchOutcome, 1)
	finished := make(chan struct{})

	go func() {
		defer close(finished)

		result, err := relay.RunOnce(ctx)
		results <- batchOutcome{result: result, err: err}
	}()

	return results, finished
}

func waitBatchOutcome(t *testing.T, results <-chan batchOutcome) batchOutcome {
	t.Helper()

	select {
	case outcome := <-results:
		return outcome
	case <-time.After(5 * time.Second):
		t.Fatal("relay RunOnce did not finish")
		return batchOutcome{}
	}
}

func TestOutboxIntegrationTwoRelays(t *testing.T) {
	fixture := setupOutboxIntegration(t)
	ctx := context.Background()

	notificationID := createNotification(t, fixture, notification.StatusPending)
	event := createOutboxEvent(t, fixture, notificationID, time.Now().Add(-time.Second), "")

	publisher := newBlockingPublisher()
	t.Cleanup(publisher.unblock)

	relayAID := uniqueRelayID("relay-a")
	relayBID := uniqueRelayID("relay-b")
	relayA := newIntegrationRelay(t, fixture, publisher, relayAID, 10)
	relayB := newIntegrationRelay(t, fixture, publisher, relayBID, 10)

	resultsA, finishedA := runRelayAsync(ctx, relayA)
	t.Cleanup(func() {
		publisher.unblock()

		select {
		case <-finishedA:
		case <-time.After(5 * time.Second):
			t.Error("relay A did not finish")
		}
	})

	publisher.waitStarted(t)

	state := readOutboxState(t, fixture.pool, event.ID)
	if state.ClaimedBy == nil || *state.ClaimedBy != relayAID {
		t.Errorf("claimed_by = %v, want %q", state.ClaimedBy, relayAID)
	}
	if calls := publisher.snapshot(); len(calls) != 1 {
		t.Fatalf("publish calls while A is blocked = %d, want 1", len(calls))
	}

	resultsB, finishedB := runRelayAsync(ctx, relayB)
	t.Cleanup(func() {
		publisher.unblock()

		select {
		case <-finishedB:
		case <-time.After(5 * time.Second):
			t.Error("relay B did not finish")
		}
	})

	outcomeB := waitBatchOutcome(t, resultsB)
	if outcomeB.err != nil {
		t.Fatalf("relay B RunOnce() error = %v", outcomeB.err)
	}
	if outcomeB.result != (outbox.BatchResult{Claimed: 0, Published: 0, Failed: 0}) {
		t.Errorf("relay B result = %+v, want empty batch", outcomeB.result)
	}
	if calls := publisher.snapshot(); len(calls) != 1 {
		t.Errorf("publish calls after B = %d, want 1", len(calls))
	}

	publisher.unblock()

	outcomeA := waitBatchOutcome(t, resultsA)
	if outcomeA.err != nil {
		t.Fatalf("relay A RunOnce() error = %v", outcomeA.err)
	}
	if outcomeA.result != (outbox.BatchResult{Claimed: 1, Published: 1, Failed: 0}) {
		t.Errorf("relay A result = %+v, want claimed/published 1", outcomeA.result)
	}

	state = readOutboxState(t, fixture.pool, event.ID)
	if state.PublishedAt == nil {
		t.Error("published_at is NULL, want set")
	}
	if state.ClaimedAt != nil || state.ClaimedBy != nil {
		t.Errorf("claim is not cleared: claimed_at=%v claimed_by=%v", state.ClaimedAt, state.ClaimedBy)
	}
	if calls := publisher.snapshot(); len(calls) != 1 {
		t.Errorf("publish calls = %d, want 1", len(calls))
	}
}

func TestOutboxIntegrationJanitorStaleClaim(t *testing.T) {
	fixture := setupOutboxIntegration(t)
	ctx := context.Background()

	notificationID := createNotification(t, fixture, notification.StatusPending)
	event := createOutboxEvent(t, fixture, notificationID, time.Now().Add(-time.Second), "")

	claimed, err := fixture.repo.Claim(ctx, "dead-relay", 1)
	if err != nil {
		t.Fatalf("Claim() error = %v", err)
	}
	if len(claimed) != 1 || claimed[0].ID != event.ID {
		t.Fatalf("Claim() returned %+v, want event %d", claimed, event.ID)
	}

	state := readOutboxState(t, fixture.pool, event.ID)
	if state.ClaimedAt == nil || state.ClaimedBy == nil {
		t.Fatal("event is not claimed after Claim()")
	}

	mustExec(t, fixture.pool,
		`UPDATE outbox SET claimed_at = now() - interval '10 minutes' WHERE id = $1`,
		event.ID,
	)

	janitor, err := outbox.NewJanitor(fixture.repo, outbox.JanitorConfig{
		Interval:        time.Minute,
		StaleClaimAfter: 5 * time.Minute,
		RetentionOutbox: 168 * time.Hour,
		Logger:          discardLogger(),
	})
	if err != nil {
		t.Fatalf("NewJanitor() error = %v", err)
	}

	janitorResult, err := janitor.RunOnce(ctx)
	if err != nil {
		t.Fatalf("janitor RunOnce() error = %v", err)
	}
	if janitorResult.ReleasedClaims < 1 {
		t.Errorf("released claims = %d, want at least 1", janitorResult.ReleasedClaims)
	}

	state = readOutboxState(t, fixture.pool, event.ID)
	if state.ClaimedAt != nil {
		t.Errorf("claimed_at = %s, want NULL", *state.ClaimedAt)
	}
	if state.ClaimedBy != nil {
		t.Errorf("claimed_by = %q, want NULL", *state.ClaimedBy)
	}
	if state.PublishedAt != nil {
		t.Errorf("published_at = %s, want NULL", *state.PublishedAt)
	}

	publisher := newFakePublisher()
	relay := newIntegrationRelay(t, fixture, publisher, uniqueRelayID("after-stale"), 10)

	result, err := relay.RunOnce(ctx)
	if err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}
	if result != (outbox.BatchResult{Claimed: 1, Published: 1, Failed: 0}) {
		t.Errorf("RunOnce() result = %+v, want claimed/published 1", result)
	}

	state = readOutboxState(t, fixture.pool, event.ID)
	if state.PublishedAt == nil {
		t.Error("published_at is NULL after relay retry, want set")
	}
}

func TestOutboxIntegrationJanitorRetention(t *testing.T) {
	fixture := setupOutboxIntegration(t)
	ctx := context.Background()

	notificationID := createNotification(t, fixture, notification.StatusPending)

	oldEvent := createOutboxEvent(t, fixture, notificationID, time.Now().Add(-time.Second), "")
	mustExec(t, fixture.pool,
		`UPDATE outbox SET published_at = now() - interval '200 hours' WHERE id = $1`,
		oldEvent.ID,
	)

	freshEvent := createOutboxEvent(t, fixture, notificationID, time.Now().Add(-time.Second), "")
	mustExec(t, fixture.pool,
		`UPDATE outbox SET published_at = now() - interval '1 hour' WHERE id = $1`,
		freshEvent.ID,
	)

	key := "outbox-it-" + uuid.NewString()
	t.Cleanup(func() {
		mustExec(t, fixture.pool, `DELETE FROM idempotency_keys WHERE key = $1`, key)
	})

	mustExec(t, fixture.pool, `
		INSERT INTO idempotency_keys (key, request_hash, notification_id, created_at, expires_at)
		VALUES ($1, $2, $3::uuid, now() - interval '48 hours', now() - interval '24 hours')
	`, key, bytes.Repeat([]byte{1}, 32), notificationID.String())

	janitor, err := outbox.NewJanitor(fixture.repo, outbox.JanitorConfig{
		Interval:        time.Minute,
		StaleClaimAfter: 5 * time.Minute,
		RetentionOutbox: 168 * time.Hour,
		Logger:          discardLogger(),
	})
	if err != nil {
		t.Fatalf("NewJanitor() error = %v", err)
	}

	result, err := janitor.RunOnce(ctx)
	if err != nil {
		t.Fatalf("janitor RunOnce() error = %v", err)
	}
	if result.DeletedPublished < 1 {
		t.Errorf("deleted published = %d, want at least 1", result.DeletedPublished)
	}
	if result.DeletedIdempotency < 1 {
		t.Errorf("deleted idempotency = %d, want at least 1", result.DeletedIdempotency)
	}

	if got := countRows(t, fixture.pool, `SELECT count(*) FROM outbox WHERE id = $1`, oldEvent.ID); got != 0 {
		t.Errorf("old outbox rows = %d, want 0", got)
	}
	if got := countRows(t, fixture.pool, `SELECT count(*) FROM outbox WHERE id = $1`, freshEvent.ID); got != 1 {
		t.Errorf("fresh outbox rows = %d, want 1", got)
	}
	if got := countRows(t, fixture.pool, `SELECT count(*) FROM idempotency_keys WHERE key = $1`, key); got != 0 {
		t.Errorf("expired idempotency keys = %d, want 0", got)
	}
}

func TestOutboxIntegrationRunFinishesBatchAfterCancel(t *testing.T) {
	fixture := setupOutboxIntegration(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	firstNotificationID := createNotification(t, fixture, notification.StatusScheduled)
	secondNotificationID := createNotification(t, fixture, notification.StatusScheduled)
	firstEvent := createOutboxEvent(t, fixture, firstNotificationID, time.Now().Add(-time.Second), "")
	secondEvent := createOutboxEvent(t, fixture, secondNotificationID, time.Now().Add(-time.Second), "")

	publisher := newBlockingPublisher()
	relay := newIntegrationRelay(t, fixture, publisher, uniqueRelayID("sigterm"), 2)

	runDone := make(chan error, 1)
	finished := make(chan struct{})

	go func() {
		defer close(finished)

		runDone <- relay.Run(ctx)
	}()

	t.Cleanup(func() {
		cancel()
		publisher.unblock()

		select {
		case <-finished:
		case <-time.After(5 * time.Second):
			t.Error("relay Run did not finish")
		}
	})

	publisher.waitStarted(t)
	cancel()
	publisher.unblock()

	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run() did not finish after cancel")
	}

	calls := publisher.snapshot()
	if len(calls) != 2 {
		t.Errorf("publish calls = %d, want 2", len(calls))
	}

	for _, event := range []notification.OutboxEvent{firstEvent, secondEvent} {
		state := readOutboxState(t, fixture.pool, event.ID)
		if state.PublishedAt == nil {
			t.Errorf("event %d published_at is NULL, want set after Run returns", event.ID)
		}
	}
}

func TestOutboxIntegrationMetricsAndStats(t *testing.T) {
	fixture := setupOutboxIntegration(t)
	ctx := context.Background()

	publisher := newFakePublisher()
	metrics := observability.NewMetrics()
	relay := newIntegrationRelayWithMetrics(t, fixture, publisher, uniqueRelayID("metrics"), 1, metrics)

	failedNotificationID := createNotification(t, fixture, notification.StatusPending)
	failedEvent := createOutboxEvent(t, fixture, failedNotificationID, time.Now().Add(-time.Second), "")

	publisher.setError(errors.New("metrics publish failure"))

	result, err := relay.RunOnce(ctx)
	if err != nil {
		t.Fatalf("failed RunOnce() error = %v", err)
	}
	if result != (outbox.BatchResult{Claimed: 1, Published: 0, Failed: 1}) {
		t.Errorf("failed RunOnce() result = %+v, want claimed/failed 1", result)
	}

	mustExec(t, fixture.pool,
		`UPDATE outbox SET available_at = now() - interval '1 second' WHERE id = $1`,
		failedEvent.ID,
	)
	publisher.setError(nil)

	result, err = relay.RunOnce(ctx)
	if err != nil {
		t.Fatalf("successful RunOnce() error = %v", err)
	}
	if result != (outbox.BatchResult{Claimed: 1, Published: 1, Failed: 0}) {
		t.Errorf("successful RunOnce() result = %+v, want claimed/published 1", result)
	}

	statsNotificationID := createNotification(t, fixture, notification.StatusPending)
	statsEvent := createOutboxEvent(t, fixture, statsNotificationID, time.Now().Add(-2*time.Second), "")

	stats, err := fixture.repo.Stats(ctx)
	if err != nil {
		t.Fatalf("Stats() error = %v", err)
	}
	pendingRows := countRows(t, fixture.pool, `SELECT count(*) FROM outbox WHERE published_at IS NULL`)
	if stats.Pending < 1 {
		t.Errorf("stats pending = %d, want at least 1", stats.Pending)
	}
	if stats.Pending != pendingRows {
		t.Errorf("stats pending = %d, database pending = %d", stats.Pending, pendingRows)
	}
	if stats.OldestAge <= 0 {
		t.Errorf("stats oldest age = %s, want positive", stats.OldestAge)
	}
	if state := readOutboxState(t, fixture.pool, statsEvent.ID); state.PublishedAt != nil {
		t.Errorf("stats event published_at = %s, want NULL", *state.PublishedAt)
	}

	families, err := metrics.Registry().Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}

	publishedFamily := metricFamily(t, families, "notifyhub_outbox_published_total")
	if publishedFamily.GetType() != dto.MetricType_COUNTER {
		t.Errorf("notifyhub_outbox_published_total type = %s, want counter", publishedFamily.GetType())
	}
	if value := counterByLabel(t, publishedFamily, "result", "success"); value <= 0 {
		t.Errorf("notifyhub_outbox_published_total{result=success} = %v, want positive", value)
	}
	if value := counterByLabel(t, publishedFamily, "result", "error"); value <= 0 {
		t.Errorf("notifyhub_outbox_published_total{result=error} = %v, want positive", value)
	}

	pendingFamily := metricFamily(t, families, "notifyhub_outbox_pending")
	if pendingFamily.GetType() != dto.MetricType_GAUGE {
		t.Errorf("notifyhub_outbox_pending type = %s, want gauge", pendingFamily.GetType())
	}
	if len(pendingFamily.GetMetric()) == 0 {
		t.Error("notifyhub_outbox_pending has no samples")
	}

	oldestFamily := metricFamily(t, families, "notifyhub_outbox_oldest_age_seconds")
	if oldestFamily.GetType() != dto.MetricType_GAUGE {
		t.Errorf("notifyhub_outbox_oldest_age_seconds type = %s, want gauge", oldestFamily.GetType())
	}
	if len(oldestFamily.GetMetric()) == 0 {
		t.Error("notifyhub_outbox_oldest_age_seconds has no samples")
	}
}

func countRows(t *testing.T, pool *pgxpool.Pool, query string, args ...any) int64 {
	t.Helper()

	var count int64
	if err := pool.QueryRow(context.Background(), query, args...).Scan(&count); err != nil {
		t.Fatalf("count query: %v", err)
	}

	return count
}

func metricFamily(t *testing.T, families []*dto.MetricFamily, name string) *dto.MetricFamily {
	t.Helper()

	for _, family := range families {
		if family.GetName() == name {
			return family
		}
	}

	t.Fatalf("metric family %q not found", name)

	return nil
}

func counterByLabel(t *testing.T, family *dto.MetricFamily, labelName, labelValue string) float64 {
	t.Helper()

	for _, metric := range family.GetMetric() {
		for _, label := range metric.GetLabel() {
			if label.GetName() == labelName && label.GetValue() == labelValue {
				return metric.GetCounter().GetValue()
			}
		}
	}

	t.Fatalf("metric %q with %s=%q not found", family.GetName(), labelName, labelValue)

	return 0
}
