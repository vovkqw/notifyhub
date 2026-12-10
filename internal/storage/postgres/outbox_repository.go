package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/vovkqw/notifyhub/internal/notification"
	"github.com/vovkqw/notifyhub/internal/outbox"
	"github.com/vovkqw/notifyhub/internal/store"
)

// OutboxRepository хранит события outbox и управляет их захватом.
type OutboxRepository struct {
	store *store.Store
}

var (
	_ outbox.Repository        = (*OutboxRepository)(nil)
	_ outbox.JanitorRepository = (*OutboxRepository)(nil)
)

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

// Claim захватывает готовые события для relayID.
func (r *OutboxRepository) Claim(ctx context.Context, relayID string, limit int) ([]notification.OutboxEvent, error) {
	rows, err := r.store.Queries().ClaimOutbox(ctx, store.ClaimOutboxParams{
		ClaimedBy: toPgText(&relayID),
		BatchSize: int32(limit), //nolint:gosec // размеры пачек помещаются в целое БД
	})
	if err != nil {
		return nil, fmt.Errorf("claim outbox events: %w", mapError(err))
	}

	result := make([]notification.OutboxEvent, 0, len(rows))
	for _, row := range rows {
		result = append(result, outboxEventFromStore(row))
	}

	return result, nil
}

// MarkPublished фиксирует успешную публикацию события и возвращает связанное
// уведомление в pending, если событие относится к доставке.
func (r *OutboxRepository) MarkPublished(ctx context.Context, event notification.OutboxEvent) error {
	err := r.store.WithTx(ctx, func(q *store.Queries) error {
		rows, err := q.MarkOutboxPublished(ctx, event.ID)
		if err != nil {
			return mapError(err)
		}
		if rows == 0 {
			return notification.ErrNotFound
		}

		if event.EventType == "delivery" && event.AggregateType == "notification" {
			if _, err := q.MarkNotificationPending(ctx, toPgUUID(event.AggregateID)); err != nil {
				return fmt.Errorf("mark notification %s pending: %w", event.AggregateID, mapError(err))
			}
		}

		return nil
	})
	if err != nil {
		return fmt.Errorf("mark outbox event %d published: %w", event.ID, err)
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

// Stats возвращает число неопубликованных событий и возраст самого старого
// готового к публикации события.
func (r *OutboxRepository) Stats(ctx context.Context) (outbox.Stats, error) {
	pending, err := r.store.Queries().CountPendingOutbox(ctx)
	if err != nil {
		return outbox.Stats{}, fmt.Errorf("count pending outbox events: %w", mapError(err))
	}

	oldestSeconds, err := r.store.Queries().OldestDueOutboxAgeSeconds(ctx)
	if err != nil {
		return outbox.Stats{}, fmt.Errorf("get oldest due outbox age: %w", mapError(err))
	}
	if oldestSeconds < 0 {
		oldestSeconds = 0
	}

	return outbox.Stats{
		Pending:   pending,
		OldestAge: time.Duration(oldestSeconds * float64(time.Second)),
	}, nil
}

// RunJanitor освобождает зависшие захваты и удаляет устаревшие записи под
// advisory-блокировкой PostgreSQL.
func (r *OutboxRepository) RunJanitor(
	ctx context.Context,
	staleBefore, publishedBefore, replayBefore time.Time,
) (outbox.JanitorResult, error) {
	var result outbox.JanitorResult

	err := r.store.WithTx(ctx, func(q *store.Queries) error {
		locked, err := q.TryOutboxJanitorLock(ctx)
		if err != nil {
			return mapError(err)
		}
		if !locked {
			return nil
		}
		result.Locked = true

		result.ReleasedClaims, err = q.ReleaseStaleOutboxClaims(ctx, toPgTimestamptz(staleBefore))
		if err != nil {
			return mapError(err)
		}

		result.DeletedPublished, err = q.DeletePublishedOutboxBefore(ctx, toPgTimestamptz(publishedBefore))
		if err != nil {
			return mapError(err)
		}

		result.DeletedIdempotency, err = q.DeleteExpiredIdempotencyKeys(ctx)
		if err != nil {
			return mapError(err)
		}

		result.DeletedReplayAudit, err = q.DeleteReplayAuditBefore(ctx, toPgTimestamptz(replayBefore))
		if err != nil {
			return mapError(err)
		}

		return nil
	})
	if err != nil {
		return outbox.JanitorResult{}, fmt.Errorf("run outbox janitor: %w", err)
	}

	return result, nil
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
		ClaimedAt:     timestamptzPtrFromPg(row.ClaimedAt),
		ClaimedBy:     textFromPg(row.ClaimedBy),
		Attempts:      int(row.Attempts),
		LastError:     textFromPg(row.LastError),
		CreatedAt:     timestamptzFromPg(row.CreatedAt),
	}
}
