//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/vovkqw/notifyhub/internal/notification"
	"github.com/vovkqw/notifyhub/internal/storage/postgres"
	"github.com/vovkqw/notifyhub/internal/store"
	"github.com/vovkqw/notifyhub/internal/testinfra"
)

func TestMain(m *testing.M) {
	os.Exit(testinfra.RunWithPostgres(m))
}

func TestNotificationRepositoryIntegration(t *testing.T) {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		t.Fatalf("create pool: %v", err)
	}
	t.Cleanup(pool.Close)

	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("ping database: %v", err)
	}

	repo := postgres.NewNotificationRepository(store.NewStore(pool))
	email := "repository@example.test"
	template := "welcome"
	now := time.Now().UTC().Truncate(time.Microsecond)

	created, err := repo.Create(ctx, notification.Notification{
		Channel:      notification.ChannelEmail,
		Email:        &email,
		TemplateSlug: &template,
		Payload:      []byte(`{"name":"Ada"}`),
		Status:       notification.StatusPending,
		ScheduledAt:  now,
	})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if created.ID == uuid.Nil {
		t.Fatal("created notification ID is nil")
	}
	if created.Email == nil || *created.Email != email {
		t.Fatalf("created email = %v, want %q", created.Email, email)
	}
	if created.WebhookEndpointID != nil {
		t.Fatalf("created webhook endpoint = %v, want nil", created.WebhookEndpointID)
	}
	if created.TemplateSlug == nil || *created.TemplateSlug != template {
		t.Fatalf("created template = %v, want %q", created.TemplateSlug, template)
	}
	if created.LastError != nil || created.DeliveredAt != nil || created.CanceledAt != nil {
		t.Fatalf("nullable fields are not nil: %#v", created)
	}

	var payload map[string]any
	if err := json.Unmarshal(created.Payload, &payload); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if payload["name"] != "Ada" {
		t.Fatalf("payload = %v, want name=Ada", payload)
	}

	got, err := repo.Get(ctx, created.ID)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if got.ID != created.ID {
		t.Fatalf("Get() ID = %s, want %s", got.ID, created.ID)
	}

	status := notification.StatusPending
	channel := notification.ChannelEmail
	list, err := repo.List(ctx, postgres.ListFilter{
		Status:  &status,
		Channel: &channel,
		Limit:   10,
	})
	if err != nil {
		t.Fatalf("List() error = %v", err)
	}
	if len(list) != 1 || list[0].ID != created.ID {
		t.Fatalf("List() = %#v, want created notification", list)
	}

	canceled, err := repo.Cancel(ctx, created.ID)
	if err != nil {
		t.Fatalf("Cancel() error = %v", err)
	}
	if canceled.Status != notification.StatusCanceled {
		t.Fatalf("Cancel() status = %q, want canceled", canceled.Status)
	}
	if canceled.CanceledAt == nil {
		t.Fatal("Cancel() did not set canceled_at")
	}

	if _, err := repo.Cancel(ctx, created.ID); !errors.Is(err, notification.ErrInvalidState) {
		t.Fatalf("second Cancel() error = %v, want ErrInvalidState", err)
	}
}

func TestNotificationRepositoryRejectsInvalidTargets(t *testing.T) {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		t.Fatalf("create pool: %v", err)
	}
	t.Cleanup(pool.Close)

	repo := postgres.NewNotificationRepository(store.NewStore(pool))
	email := "repository@example.test"
	template := "welcome"
	endpointID := uuid.New()

	_, err = repo.Create(ctx, notification.Notification{
		Channel:           notification.ChannelEmail,
		Email:             &email,
		WebhookEndpointID: &endpointID,
		TemplateSlug:      &template,
		Payload:           []byte(`{}`),
		Status:            notification.StatusPending,
		ScheduledAt:       time.Now().UTC(),
	})
	if err == nil {
		t.Fatal("Create() accepted notification with two targets")
	}
}
