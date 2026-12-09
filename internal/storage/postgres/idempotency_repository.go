package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/vovkqw/notifyhub/internal/notification"
	"github.com/vovkqw/notifyhub/internal/store"
)

// IdempotencyRepository хранит ключи идемпотентности create-запросов.
type IdempotencyRepository struct {
	store *store.Store
}

// NewIdempotencyRepository собирает репозиторий поверх s.
func NewIdempotencyRepository(s *store.Store) *IdempotencyRepository {
	return &IdempotencyRepository{store: s}
}

// Get возвращает ключ идемпотентности по значению.
func (r *IdempotencyRepository) Get(ctx context.Context, key string) (notification.IdempotencyKey, error) {
	row, err := r.store.Queries().GetIdempotencyKey(ctx, key)
	if err != nil {
		return notification.IdempotencyKey{}, fmt.Errorf("get idempotency key: %w", mapError(err))
	}

	return idempotencyKeyFromStore(row), nil
}

// Create вставляет ключ идемпотентности, а дубликаты отдаёт как ErrIdempotencyConflict.
func (r *IdempotencyRepository) Create(ctx context.Context, key string, hash []byte, notificationID uuid.UUID, expiresAt time.Time) (notification.IdempotencyKey, error) {
	row, err := r.store.Queries().CreateIdempotencyKey(ctx, store.CreateIdempotencyKeyParams{
		Key:            key,
		RequestHash:    hash,
		NotificationID: toPgUUID(notificationID),
		ExpiresAt:      toPgTimestamptz(expiresAt),
	})
	if err != nil {
		return notification.IdempotencyKey{}, fmt.Errorf("create idempotency key: %w", mapIdempotencyError(err))
	}

	return idempotencyKeyFromStore(row), nil
}

// DeleteExpired удаляет просроченные ключи и возвращает число удалённых.
func (r *IdempotencyRepository) DeleteExpired(ctx context.Context) (int64, error) {
	deleted, err := r.store.Queries().DeleteExpiredIdempotencyKeys(ctx)
	if err != nil {
		return 0, fmt.Errorf("delete expired idempotency keys: %w", mapError(err))
	}

	return deleted, nil
}

func idempotencyKeyFromStore(row store.IdempotencyKey) notification.IdempotencyKey {
	return notification.IdempotencyKey{
		Key:            row.Key,
		RequestHash:    row.RequestHash,
		NotificationID: uuidFromPg(row.NotificationID),
		CreatedAt:      timestamptzFromPg(row.CreatedAt),
		ExpiresAt:      timestamptzFromPg(row.ExpiresAt),
	}
}
