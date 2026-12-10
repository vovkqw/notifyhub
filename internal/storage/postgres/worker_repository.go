package postgres

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/vovkqw/notifyhub/internal/notification"
	"github.com/vovkqw/notifyhub/internal/store"
	"github.com/vovkqw/notifyhub/internal/worker"
)

const (
	notificationLockQuery     = `SELECT pg_try_advisory_lock(hashtextextended($1::text, 0))`
	notificationUnlockQuery   = `SELECT pg_advisory_unlock(hashtextextended($1::text, 0))`
	notificationUnlockTimeout = 2 * time.Second
)

// WorkerRepository реализует worker.Repository поверх PostgreSQL.
type WorkerRepository struct {
	pool  *pgxpool.Pool
	store *store.Store
}

var _ worker.Repository = (*WorkerRepository)(nil)

// NewWorkerRepository собирает репозиторий поверх пула и store.
func NewWorkerRepository(pool *pgxpool.Pool, s *store.Store) *WorkerRepository {
	return &WorkerRepository{pool: pool, store: s}
}

// WithNotificationLock выполняет fn под advisory lock уведомления на выделенном соединении.
func (r *WorkerRepository) WithNotificationLock(
	ctx context.Context,
	notificationID uuid.UUID,
	fn func(context.Context) error,
) (locked bool, err error) {
	conn, err := r.pool.Acquire(ctx)
	if err != nil {
		return false, fmt.Errorf("acquire connection for notification %s lock: %w", notificationID, err)
	}

	destroyed := false
	defer func() {
		if !destroyed {
			conn.Release()
		}
	}()

	key := notificationID.String()

	if err := conn.QueryRow(ctx, notificationLockQuery, key).Scan(&locked); err != nil {
		return false, fmt.Errorf("try notification %s lock: %w", notificationID, err)
	}
	if !locked {
		return false, nil
	}

	defer func() {
		unlockCtx, cancel := context.WithTimeout(context.Background(), notificationUnlockTimeout)
		defer cancel()

		var unlocked bool

		unlockErr := conn.QueryRow(unlockCtx, notificationUnlockQuery, key).Scan(&unlocked)
		if unlockErr == nil && !unlocked {
			unlockErr = errors.New("advisory lock is not held")
		}
		if unlockErr == nil {
			return
		}

		// Соединение с неотпущенным lock нельзя возвращать в пул.
		destroyed = true
		hijacked := conn.Hijack()
		_ = hijacked.Close(context.Background())

		if err == nil {
			err = fmt.Errorf("unlock notification %s: %w", notificationID, unlockErr)
		}
	}()

	return true, fn(ctx)
}

// GetNotification возвращает уведомление по ID.
func (r *WorkerRepository) GetNotification(ctx context.Context, id uuid.UUID) (notification.Notification, error) {
	row, err := r.store.Queries().GetNotification(ctx, toPgUUID(id))
	if err != nil {
		return notification.Notification{}, fmt.Errorf("get notification %s: %w", id, mapError(err))
	}

	return notificationFromStore(row), nil
}

// GetTemplate возвращает шаблон по slug.
func (r *WorkerRepository) GetTemplate(ctx context.Context, slug string) (notification.Template, error) {
	row, err := r.store.Queries().GetTemplate(ctx, slug)
	if err != nil {
		return notification.Template{}, fmt.Errorf("get template %q: %w", slug, mapError(err))
	}

	return notification.Template{
		Slug:      row.Slug,
		Channel:   row.Channel,
		Subject:   row.Subject,
		Body:      row.Body,
		CreatedAt: timestamptzFromPg(row.CreatedAt),
		UpdatedAt: timestamptzFromPg(row.UpdatedAt),
	}, nil
}

// GetWebhookEndpoint возвращает webhook endpoint по ID.
func (r *WorkerRepository) GetWebhookEndpoint(ctx context.Context, id uuid.UUID) (notification.WebhookEndpoint, error) {
	row, err := r.store.Queries().GetWebhookEndpoint(ctx, toPgUUID(id))
	if err != nil {
		return notification.WebhookEndpoint{}, fmt.Errorf("get webhook endpoint %s: %w", id, mapError(err))
	}

	return webhookEndpointFromStore(row), nil
}

// SaveResult сохраняет попытку и обновляет статус уведомления в одной транзакции.
func (r *WorkerRepository) SaveResult(ctx context.Context, result worker.AttemptResult) error {
	err := r.store.WithTx(ctx, func(q *store.Queries) error {
		_, err := q.CreateNotificationAttemptIgnoreConflict(ctx, store.CreateNotificationAttemptIgnoreConflictParams{
			NotificationID: toPgUUID(result.NotificationID),
			AttemptNo:      int32(result.AttemptNo), //nolint:gosec // номера попыток помещаются в целое БД
			Outcome:        string(result.Outcome),
			ProviderStatus: toPgInt4(result.ProviderStatus),
			Error:          toPgText(result.Error),
			DurationMs:     durationMilliseconds(result.Duration),
			StartedAt:      toPgTimestamptz(result.StartedAt),
			FinishedAt:     toPgTimestamptz(result.FinishedAt),
		})
		if err != nil {
			return fmt.Errorf("insert notification attempt: %w", mapError(err))
		}

		rows, err := q.UpdateNotificationResult(ctx, store.UpdateNotificationResultParams{
			Status:    string(result.Status),
			Attempts:  int32(result.AttemptNo), //nolint:gosec // номера попыток помещаются в целое БД
			LastError: toPgText(result.LastError),
			ID:        toPgUUID(result.NotificationID),
		})
		if err != nil {
			return fmt.Errorf("update notification result: %w", mapError(err))
		}
		if rows == 0 {
			return fmt.Errorf("update notification result: %w", notification.ErrInvalidState)
		}

		return nil
	})
	if err != nil {
		return fmt.Errorf("save notification %s attempt %d: %w", result.NotificationID, result.AttemptNo, err)
	}

	return nil
}

func durationMilliseconds(duration time.Duration) pgtype.Int4 {
	milliseconds := duration.Milliseconds()
	switch {
	case milliseconds < 0:
		milliseconds = 0
	case milliseconds > math.MaxInt32:
		milliseconds = math.MaxInt32
	}

	return pgtype.Int4{Int32: int32(milliseconds), Valid: true} //nolint:gosec // значение ограничено диапазоном int32
}
