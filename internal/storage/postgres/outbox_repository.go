package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/vovkqw/notifyhub/internal/notification"
	"github.com/vovkqw/notifyhub/internal/store"
)

// OutboxRepository хранит события для outbox relay.
type OutboxRepository struct {
	store *store.Store
}

// NewOutboxRepository собирает репозиторий поверх s.
func NewOutboxRepository(s *store.Store) *OutboxRepository {
	return &OutboxRepository{store: s}
}

// Create вставляет событие outbox и возвращает сохранённую строку.
func (r *OutboxRepository) Create(ctx context.Context, event notification.OutboxEvent) (notification.OutboxEvent, error) {
	row, err := r.store.Queries().CreateOutboxEvent(ctx, store.CreateOutboxEventParams{
		MessageID:     toPgUUID(event.MessageID),
		AggregateType: event.AggregateType,
		AggregateID:   toPgUUID(event.AggregateID),
		EventType:     event.EventType,
		Payload:       []byte(event.Payload),
		TraceParent:   toPgText(event.TraceParent),
		AvailableAt:   toPgTimestamptz(event.AvailableAt),
	})
	if err != nil {
		return notification.OutboxEvent{}, fmt.Errorf("create outbox event: %w", mapError(err))
	}

	return outboxEventFromStore(row), nil
}

// LockDue захватывает готовые события через FOR UPDATE SKIP LOCKED. q должен
// быть транзакционным handle из Store.WithTx, чтобы блокировки держались
// до коммита этой транзакции.
func (r *OutboxRepository) LockDue(ctx context.Context, q *store.Queries, limit int) ([]notification.OutboxEvent, error) {
	rows, err := q.LockDueOutbox(ctx, int32(limit)) //nolint:gosec // размеры пачек помещаются в целое БД
	if err != nil {
		return nil, fmt.Errorf("lock due outbox events: %w", mapError(err))
	}

	result := make([]notification.OutboxEvent, 0, len(rows))
	for _, row := range rows {
		result = append(result, outboxEventFromStore(row))
	}

	return result, nil
}

// MarkPublished фиксирует успешную публикацию.
func (r *OutboxRepository) MarkPublished(ctx context.Context, id int64) error {
	rows, err := r.store.Queries().MarkOutboxPublished(ctx, id)
	if err != nil {
		return fmt.Errorf("mark outbox event %d published: %w", id, mapError(err))
	}
	if rows == 0 {
		return fmt.Errorf("mark outbox event %d published: %w", id, notification.ErrNotFound)
	}

	return nil
}

// MarkFailed фиксирует неудачную публикацию и планирует retry.
func (r *OutboxRepository) MarkFailed(ctx context.Context, id int64, lastError string, availableAt time.Time) error {
	rows, err := r.store.Queries().MarkOutboxFailed(ctx, store.MarkOutboxFailedParams{
		LastError:   toPgText(&lastError),
		AvailableAt: toPgTimestamptz(availableAt),
		ID:          id,
	})
	if err != nil {
		return fmt.Errorf("mark outbox event %d failed: %w", id, mapError(err))
	}
	if rows == 0 {
		return fmt.Errorf("mark outbox event %d failed: %w", id, notification.ErrNotFound)
	}

	return nil
}

// DeletePublishedBefore удаляет опубликованные события старше before.
func (r *OutboxRepository) DeletePublishedBefore(ctx context.Context, before time.Time) (int64, error) {
	deleted, err := r.store.Queries().DeletePublishedOutboxBefore(ctx, toPgTimestamptz(before))
	if err != nil {
		return 0, fmt.Errorf("delete published outbox events: %w", mapError(err))
	}

	return deleted, nil
}

func outboxEventFromStore(row store.Outbox) notification.OutboxEvent {
	return notification.OutboxEvent{
		ID:            row.ID,
		MessageID:     uuidFromPg(row.MessageID),
		AggregateType: row.AggregateType,
		AggregateID:   uuidFromPg(row.AggregateID),
		EventType:     row.EventType,
		Payload:       json.RawMessage(row.Payload),
		TraceParent:   textFromPg(row.TraceParent),
		AvailableAt:   timestamptzFromPg(row.AvailableAt),
		PublishedAt:   timestamptzPtrFromPg(row.PublishedAt),
		Attempts:      int(row.Attempts),
		LastError:     textFromPg(row.LastError),
		CreatedAt:     timestamptzFromPg(row.CreatedAt),
	}
}
