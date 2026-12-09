package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/vovkqw/notifyhub/internal/notification"
	"github.com/vovkqw/notifyhub/internal/store"
)

// NotificationRepository persists notifications and their delivery attempts.
type NotificationRepository struct {
	store *store.Store
}

// NewNotificationRepository builds a repository backed by s.
func NewNotificationRepository(s *store.Store) *NotificationRepository {
	return &NotificationRepository{store: s}
}

// ListFilter narrows and paginates notification list results.
type ListFilter struct {
	Status          *notification.Status
	Channel         *notification.Channel
	CursorCreatedAt *time.Time
	CursorID        *uuid.UUID
	Limit           int
}

// Create inserts a notification and returns the stored row.
func (r *NotificationRepository) Create(ctx context.Context, n notification.Notification) (notification.Notification, error) {
	row, err := r.store.Queries().CreateNotification(ctx, store.CreateNotificationParams{
		Channel:           string(n.Channel),
		Email:             toPgText(n.Email),
		WebhookEndpointID: toPgUUIDPtr(n.WebhookEndpointID),
		TemplateSlug:      toPgText(n.TemplateSlug),
		Payload:           []byte(n.Payload),
		Status:            string(n.Status),
		ScheduledAt:       toPgTimestamptz(n.ScheduledAt),
	})
	if err != nil {
		return notification.Notification{}, fmt.Errorf("create notification: %w", mapError(err))
	}

	return notificationFromStore(row), nil
}

// Get returns a notification by ID.
func (r *NotificationRepository) Get(ctx context.Context, id uuid.UUID) (notification.Notification, error) {
	row, err := r.store.Queries().GetNotification(ctx, toPgUUID(id))
	if err != nil {
		return notification.Notification{}, fmt.Errorf("get notification %s: %w", id, mapError(err))
	}

	return notificationFromStore(row), nil
}

// List returns notifications ordered by creation time and ID descending.
func (r *NotificationRepository) List(ctx context.Context, filter ListFilter) ([]notification.Notification, error) {
	params := store.ListNotificationsParams{
		CursorCreatedAt: toPgTimestamptzPtr(filter.CursorCreatedAt),
		CursorID:        toPgUUIDPtr(filter.CursorID),
		PageSize:        int32(filter.Limit), //nolint:gosec // page limits are bounded by callers
	}
	if filter.Status != nil {
		params.Status = pgtype.Text{String: string(*filter.Status), Valid: true}
	}
	if filter.Channel != nil {
		params.Channel = pgtype.Text{String: string(*filter.Channel), Valid: true}
	}

	rows, err := r.store.Queries().ListNotifications(ctx, params)
	if err != nil {
		return nil, fmt.Errorf("list notifications: %w", mapError(err))
	}

	result := make([]notification.Notification, 0, len(rows))
	for _, row := range rows {
		result = append(result, notificationFromStore(row))
	}

	return result, nil
}

// Cancel moves a non-terminal notification to canceled.
func (r *NotificationRepository) Cancel(ctx context.Context, id uuid.UUID) (notification.Notification, error) {
	row, err := r.store.Queries().CancelNotification(ctx, toPgUUID(id))
	switch {
	case err == nil:
		return notificationFromStore(row), nil
	case errors.Is(err, pgx.ErrNoRows):
		if _, getErr := r.Get(ctx, id); getErr != nil {
			return notification.Notification{}, getErr
		}

		return notification.Notification{}, fmt.Errorf("cancel notification %s: %w", id, notification.ErrInvalidState)
	default:
		return notification.Notification{}, fmt.Errorf("cancel notification %s: %w", id, mapError(err))
	}
}

// UpdateResult persists the latest delivery result for a non-terminal notification.
func (r *NotificationRepository) UpdateResult(ctx context.Context, id uuid.UUID, status notification.Status, attempts int, lastError *string) error {
	rows, err := r.store.Queries().UpdateNotificationResult(ctx, store.UpdateNotificationResultParams{
		Status:    string(status),
		Attempts:  int32(attempts), //nolint:gosec // attempt counts fit the database integer range
		LastError: toPgText(lastError),
		ID:        toPgUUID(id),
	})
	if err != nil {
		return fmt.Errorf("update notification %s result: %w", id, mapError(err))
	}
	if rows > 0 {
		return nil
	}

	if _, err := r.Get(ctx, id); err != nil {
		return err
	}

	return fmt.Errorf("update notification %s result: %w", id, notification.ErrInvalidState)
}

// CreateAttempt records one delivery attempt.
func (r *NotificationRepository) CreateAttempt(ctx context.Context, attempt notification.Attempt) (notification.Attempt, error) {
	row, err := r.store.Queries().CreateNotificationAttempt(ctx, store.CreateNotificationAttemptParams{
		NotificationID: toPgUUID(attempt.NotificationID),
		AttemptNo:      int32(attempt.AttemptNo), //nolint:gosec // attempt numbers fit the database integer range
		Outcome:        string(attempt.Outcome),
		ProviderStatus: toPgInt4(attempt.ProviderStatus),
		Error:          toPgText(attempt.Error),
		DurationMs:     toPgInt4(attempt.DurationMS),
		StartedAt:      toPgTimestamptz(attempt.StartedAt),
		FinishedAt:     toPgTimestamptzPtr(attempt.FinishedAt),
	})
	if err != nil {
		return notification.Attempt{}, fmt.Errorf("create notification attempt: %w", mapError(err))
	}

	return attemptFromStore(row), nil
}

// ListAttempts returns all attempts for a notification ordered by attempt number.
func (r *NotificationRepository) ListAttempts(ctx context.Context, notificationID uuid.UUID) ([]notification.Attempt, error) {
	rows, err := r.store.Queries().ListNotificationAttempts(ctx, toPgUUID(notificationID))
	if err != nil {
		return nil, fmt.Errorf("list notification attempts: %w", mapError(err))
	}

	result := make([]notification.Attempt, 0, len(rows))
	for _, row := range rows {
		result = append(result, attemptFromStore(row))
	}

	return result, nil
}

func notificationFromStore(row store.Notification) notification.Notification {
	return notification.Notification{
		ID:                uuidFromPg(row.ID),
		Channel:           notification.Channel(row.Channel),
		Email:             textFromPg(row.Email),
		WebhookEndpointID: uuidPtrFromPg(row.WebhookEndpointID),
		TemplateSlug:      textFromPg(row.TemplateSlug),
		Payload:           json.RawMessage(row.Payload),
		Status:            notification.Status(row.Status),
		ScheduledAt:       timestamptzFromPg(row.ScheduledAt),
		Attempts:          int(row.Attempts),
		LastError:         textFromPg(row.LastError),
		DeliveredAt:       timestamptzPtrFromPg(row.DeliveredAt),
		CanceledAt:        timestamptzPtrFromPg(row.CanceledAt),
		CreatedAt:         timestamptzFromPg(row.CreatedAt),
		UpdatedAt:         timestamptzFromPg(row.UpdatedAt),
	}
}

func attemptFromStore(row store.NotificationAttempt) notification.Attempt {
	return notification.Attempt{
		ID:             row.ID,
		NotificationID: uuidFromPg(row.NotificationID),
		AttemptNo:      int(row.AttemptNo),
		Outcome:        notification.Outcome(row.Outcome),
		ProviderStatus: int4FromPg(row.ProviderStatus),
		Error:          textFromPg(row.Error),
		DurationMS:     int4FromPg(row.DurationMs),
		StartedAt:      timestamptzFromPg(row.StartedAt),
		FinishedAt:     timestamptzPtrFromPg(row.FinishedAt),
	}
}

func toPgUUID(id uuid.UUID) pgtype.UUID {
	return pgtype.UUID{Bytes: id, Valid: true}
}

func toPgUUIDPtr(id *uuid.UUID) pgtype.UUID {
	if id == nil {
		return pgtype.UUID{}
	}

	return toPgUUID(*id)
}

func uuidFromPg(id pgtype.UUID) uuid.UUID {
	if !id.Valid {
		return uuid.Nil
	}

	return uuid.UUID(id.Bytes)
}

func uuidPtrFromPg(id pgtype.UUID) *uuid.UUID {
	if !id.Valid {
		return nil
	}

	value := uuid.UUID(id.Bytes)

	return &value
}

func toPgText(value *string) pgtype.Text {
	if value == nil {
		return pgtype.Text{}
	}

	return pgtype.Text{String: *value, Valid: true}
}

func textFromPg(value pgtype.Text) *string {
	if !value.Valid {
		return nil
	}

	result := value.String

	return &result
}

func toPgInt4(value *int32) pgtype.Int4 {
	if value == nil {
		return pgtype.Int4{}
	}

	return pgtype.Int4{Int32: *value, Valid: true}
}

func int4FromPg(value pgtype.Int4) *int32 {
	if !value.Valid {
		return nil
	}

	result := value.Int32

	return &result
}

func toPgTimestamptz(value time.Time) pgtype.Timestamptz {
	return pgtype.Timestamptz{Time: value, Valid: true}
}

func toPgTimestamptzPtr(value *time.Time) pgtype.Timestamptz {
	if value == nil {
		return pgtype.Timestamptz{}
	}

	return toPgTimestamptz(*value)
}

func timestamptzFromPg(value pgtype.Timestamptz) time.Time {
	if !value.Valid {
		return time.Time{}
	}

	return value.Time
}

func timestamptzPtrFromPg(value pgtype.Timestamptz) *time.Time {
	if !value.Valid {
		return nil
	}

	result := value.Time

	return &result
}
