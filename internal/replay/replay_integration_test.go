//go:build integration

package replay_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/vovkqw/notifyhub/internal/broker"
	"github.com/vovkqw/notifyhub/internal/notification"
	"github.com/vovkqw/notifyhub/internal/replay"
	"github.com/vovkqw/notifyhub/internal/storage/postgres"
	"github.com/vovkqw/notifyhub/internal/store"
)

func TestReplayIntegration(t *testing.T) {
	pool, service := setupReplayIntegration(t)
	ctx := context.Background()

	notificationID := createDeadNotification(t, pool, store.NewStore(pool))
	originalMessageID := uuid.New()
	request := replay.Request{
		NotificationID:    notificationID,
		OriginalMessageID: originalMessageID,
		Channel:           notification.ChannelEmail,
		Actor:             "operator",
		Reason:            "provider recovered",
	}

	before := readNotificationState(t, pool, notificationID)

	result, err := service.Replay(ctx, request)
	if err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	if result.NotificationID != notificationID {
		t.Errorf("result notification ID = %s, want %s", result.NotificationID, notificationID)
	}
	if result.OriginalMessageID != originalMessageID {
		t.Errorf("result original message ID = %s, want %s", result.OriginalMessageID, originalMessageID)
	}
	if result.NewMessageID == uuid.Nil {
		t.Fatal("result new message ID is nil")
	}
	if result.Channel != notification.ChannelEmail {
		t.Errorf("result channel = %q, want %q", result.Channel, notification.ChannelEmail)
	}
	if result.Actor != request.Actor || result.Reason != request.Reason {
		t.Errorf("result actor/reason = %q/%q, want %q/%q", result.Actor, result.Reason, request.Actor, request.Reason)
	}

	after := readNotificationState(t, pool, notificationID)
	assertReplayNotificationState(t, after, notification.StatusPending)
	if after.Attempts != 0 {
		t.Errorf("attempts = %d, want 0", after.Attempts)
	}
	if after.LastError.Valid {
		t.Errorf("last_error = %q, want NULL", after.LastError.String)
	}
	if !after.UpdatedAt.After(before.UpdatedAt) {
		t.Errorf("updated_at = %s, want after %s", after.UpdatedAt, before.UpdatedAt)
	}

	assertIntegrationCount(t, pool, 1,
		`SELECT count(*) FROM outbox WHERE aggregate_id = $1::uuid`,
		notificationID.String(),
	)
	outbox := readReplayOutbox(t, pool, notificationID)
	if outbox.MessageID != result.NewMessageID {
		t.Errorf("outbox message ID = %s, want %s", outbox.MessageID, result.NewMessageID)
	}
	if outbox.EventType != "delivery" {
		t.Errorf("outbox event_type = %q, want delivery", outbox.EventType)
	}
	if outbox.PublishedAt.Valid {
		t.Errorf("outbox published_at = %s, want NULL", outbox.PublishedAt.Time)
	}

	var payload broker.Message
	if err := json.Unmarshal(outbox.Payload, &payload); err != nil {
		t.Fatalf("unmarshal outbox payload: %v", err)
	}
	if payload.Version != broker.MessageVersion {
		t.Errorf("payload version = %d, want %d", payload.Version, broker.MessageVersion)
	}
	if payload.MessageID != result.NewMessageID {
		t.Errorf("payload message ID = %s, want %s", payload.MessageID, result.NewMessageID)
	}
	if payload.NotificationID != notificationID {
		t.Errorf("payload notification ID = %s, want %s", payload.NotificationID, notificationID)
	}
	if payload.Channel != notification.ChannelEmail {
		t.Errorf("payload channel = %q, want %q", payload.Channel, notification.ChannelEmail)
	}
	if payload.Attempt != 1 {
		t.Errorf("payload attempt = %d, want 1", payload.Attempt)
	}

	assertIntegrationCount(t, pool, 1,
		`SELECT count(*) FROM replay_audit WHERE notification_id = $1::uuid`,
		notificationID.String(),
	)
	audit := readReplayAudit(t, pool, notificationID)
	if audit.OriginalMessageID != originalMessageID {
		t.Errorf("audit original message ID = %s, want %s", audit.OriginalMessageID, originalMessageID)
	}
	if audit.NewMessageID != result.NewMessageID {
		t.Errorf("audit new message ID = %s, want %s", audit.NewMessageID, result.NewMessageID)
	}
	if audit.Actor != request.Actor || audit.Reason != request.Reason {
		t.Errorf("audit actor/reason = %q/%q, want %q/%q", audit.Actor, audit.Reason, request.Actor, request.Reason)
	}

	_, err = service.Replay(ctx, request)
	if !errors.Is(err, replay.ErrNotReplayable) {
		t.Fatalf("repeated Replay() error = %v, want ErrNotReplayable", err)
	}

	afterRepeat := readNotificationState(t, pool, notificationID)
	if afterRepeat != after {
		t.Errorf("notification changed after repeated replay: got %+v, want %+v", afterRepeat, after)
	}
	assertIntegrationCount(t, pool, 1,
		`SELECT count(*) FROM outbox WHERE aggregate_id = $1::uuid`,
		notificationID.String(),
	)
	assertIntegrationCount(t, pool, 1,
		`SELECT count(*) FROM replay_audit WHERE notification_id = $1::uuid`,
		notificationID.String(),
	)

	dryRun, err := service.DryRun(request)
	if err != nil {
		t.Fatalf("DryRun() error = %v", err)
	}
	if dryRun.NotificationID != notificationID || dryRun.OriginalMessageID != originalMessageID {
		t.Errorf("dry-run IDs = %s/%s, want %s/%s",
			dryRun.NotificationID,
			dryRun.OriginalMessageID,
			notificationID,
			originalMessageID,
		)
	}
	if dryRun.NewMessageID == uuid.Nil {
		t.Error("dry-run new message ID is nil")
	}

	afterDryRun := readNotificationState(t, pool, notificationID)
	if afterDryRun != after {
		t.Errorf("notification changed after dry-run: got %+v, want %+v", afterDryRun, after)
	}
	assertIntegrationCount(t, pool, 1,
		`SELECT count(*) FROM outbox WHERE aggregate_id = $1::uuid`,
		notificationID.String(),
	)
	assertIntegrationCount(t, pool, 1,
		`SELECT count(*) FROM replay_audit WHERE notification_id = $1::uuid`,
		notificationID.String(),
	)
}

type replayNotificationState struct {
	Status    string
	Attempts  int32
	LastError pgtype.Text
	UpdatedAt time.Time
}

type replayOutbox struct {
	MessageID   uuid.UUID
	EventType   string
	Payload     []byte
	PublishedAt pgtype.Timestamptz
}

type replayAuditRow struct {
	OriginalMessageID uuid.UUID
	NewMessageID      uuid.UUID
	Actor             string
	Reason            string
}

func setupReplayIntegration(t *testing.T) (*pgxpool.Pool, *replay.Service) {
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
	service, err := replay.NewService(postgres.NewReplayRepository(st), nil)
	if err != nil {
		t.Fatalf("create replay service: %v", err)
	}

	return pool, service
}

func createDeadNotification(t *testing.T, pool *pgxpool.Pool, st *store.Store) uuid.UUID {
	t.Helper()

	ctx := context.Background()

	row, err := st.Queries().CreateNotification(ctx, store.CreateNotificationParams{
		Channel: string(notification.ChannelEmail),
		Email: pgtype.Text{
			String: "it-" + uuid.NewString() + "@example.test",
			Valid:  true,
		},
		TemplateSlug: pgtype.Text{String: "welcome", Valid: true},
		Payload:      []byte(`{"name":"Replay"}`),
		Status:       string(notification.StatusDead),
		ScheduledAt:  pgtype.Timestamptz{Time: time.Now().UTC(), Valid: true},
	})
	if err != nil {
		t.Fatalf("create notification: %v", err)
	}
	if !row.ID.Valid {
		t.Fatal("created notification has invalid ID")
	}

	notificationID := uuid.UUID(row.ID.Bytes)
	t.Cleanup(func() { cleanupReplayIntegration(t, pool, notificationID) })

	if _, err := pool.Exec(ctx, `
		UPDATE notifications
		SET attempts = 5,
		    last_error = 'smtp: timeout',
		    updated_at = now() - interval '1 hour'
		WHERE id = $1::uuid
	`, notificationID.String()); err != nil {
		t.Fatalf("mark notification dead: %v", err)
	}

	return notificationID
}

func readNotificationState(
	t *testing.T,
	pool *pgxpool.Pool,
	notificationID uuid.UUID,
) replayNotificationState {
	t.Helper()

	var state replayNotificationState
	if err := pool.QueryRow(context.Background(), `
		SELECT status, attempts, last_error, updated_at
		FROM notifications
		WHERE id = $1::uuid
	`, notificationID.String()).Scan(
		&state.Status,
		&state.Attempts,
		&state.LastError,
		&state.UpdatedAt,
	); err != nil {
		t.Fatalf("read notification state: %v", err)
	}

	return state
}

func readReplayOutbox(t *testing.T, pool *pgxpool.Pool, notificationID uuid.UUID) replayOutbox {
	t.Helper()

	var (
		row         replayOutbox
		messageID   pgtype.UUID
		publishedAt pgtype.Timestamptz
	)
	if err := pool.QueryRow(context.Background(), `
		SELECT message_id, event_type, payload, published_at
		FROM outbox
		WHERE aggregate_id = $1::uuid
	`, notificationID.String()).Scan(
		&messageID,
		&row.EventType,
		&row.Payload,
		&publishedAt,
	); err != nil {
		t.Fatalf("read replay outbox: %v", err)
	}

	row.MessageID = uuid.UUID(messageID.Bytes)
	row.PublishedAt = publishedAt

	return row
}

func readReplayAudit(t *testing.T, pool *pgxpool.Pool, notificationID uuid.UUID) replayAuditRow {
	t.Helper()

	var (
		row               replayAuditRow
		originalMessageID pgtype.UUID
		newMessageID      pgtype.UUID
	)
	if err := pool.QueryRow(context.Background(), `
		SELECT original_message_id, new_message_id, actor, reason
		FROM replay_audit
		WHERE notification_id = $1::uuid
	`, notificationID.String()).Scan(
		&originalMessageID,
		&newMessageID,
		&row.Actor,
		&row.Reason,
	); err != nil {
		t.Fatalf("read replay audit: %v", err)
	}

	row.OriginalMessageID = uuid.UUID(originalMessageID.Bytes)
	row.NewMessageID = uuid.UUID(newMessageID.Bytes)

	return row
}

func assertReplayNotificationState(t *testing.T, state replayNotificationState, status notification.Status) {
	t.Helper()

	if state.Status != string(status) {
		t.Errorf("status = %q, want %q", state.Status, status)
	}
}

func assertIntegrationCount(t *testing.T, pool *pgxpool.Pool, want int, query string, args ...any) {
	t.Helper()

	var got int
	if err := pool.QueryRow(context.Background(), query, args...).Scan(&got); err != nil {
		t.Fatalf("count query failed: %v", err)
	}
	if got != want {
		t.Errorf("count = %d, want %d", got, want)
	}
}

func cleanupReplayIntegration(t *testing.T, pool *pgxpool.Pool, notificationID uuid.UUID) {
	t.Helper()

	ctx := context.Background()

	if _, err := pool.Exec(ctx, `
		DELETE FROM outbox
		WHERE aggregate_id = $1::uuid
		   OR payload->>'notification_id' = $1::text
	`, notificationID.String()); err != nil {
		t.Errorf("delete outbox rows for %s: %v", notificationID, err)
	}
	if _, err := pool.Exec(ctx,
		`DELETE FROM notifications WHERE id = $1::uuid`,
		notificationID.String(),
	); err != nil {
		t.Errorf("delete notification %s: %v", notificationID, err)
	}
}
