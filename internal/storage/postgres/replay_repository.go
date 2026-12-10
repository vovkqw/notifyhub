package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/vovkqw/notifyhub/internal/broker"
	"github.com/vovkqw/notifyhub/internal/notification"
	"github.com/vovkqw/notifyhub/internal/replay"
	"github.com/vovkqw/notifyhub/internal/store"
)

// ReplayRepository возвращает уведомления в доставку и пишет audit.
type ReplayRepository struct {
	store *store.Store
}

var _ replay.Repository = (*ReplayRepository)(nil)

// NewReplayRepository собирает репозиторий поверх s.
func NewReplayRepository(s *store.Store) *ReplayRepository {
	return &ReplayRepository{store: s}
}

// Replay в одной транзакции сбрасывает уведомление, создаёт событие outbox
// и записывает audit.
func (r *ReplayRepository) Replay(
	ctx context.Context,
	request replay.Request,
	newMessageID uuid.UUID,
) (replay.Result, error) {
	var result replay.Result

	err := r.store.WithTx(ctx, func(q *store.Queries) error {
		row, err := q.ResetNotificationForReplay(ctx, toPgUUID(request.NotificationID))
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("%w: notification %s", replay.ErrNotReplayable, request.NotificationID)
		}
		if err != nil {
			return fmt.Errorf("reset notification %s for replay: %w", request.NotificationID, mapError(err))
		}

		channel := notification.Channel(row.Channel)
		if !channel.Valid() {
			return fmt.Errorf("reset notification %s for replay: invalid channel %q", request.NotificationID, row.Channel)
		}

		payload, err := json.Marshal(broker.Message{
			Version:        broker.MessageVersion,
			MessageID:      newMessageID,
			NotificationID: request.NotificationID,
			Channel:        channel,
			Attempt:        1,
		})
		if err != nil {
			return fmt.Errorf("marshal replay outbox payload: %w", err)
		}

		if _, err := q.CreateOutboxEvent(ctx, store.CreateOutboxEventParams{
			MessageID:     toPgUUID(newMessageID),
			AggregateType: "notification",
			AggregateID:   toPgUUID(request.NotificationID),
			EventType:     "delivery",
			Payload:       payload,
			TraceParent:   toPgText(nil),
			AvailableAt:   toPgTimestamptz(time.Now()),
		}); err != nil {
			return fmt.Errorf("create replay outbox event: %w", mapError(err))
		}

		if err := q.CreateReplayAudit(ctx, store.CreateReplayAuditParams{
			NotificationID:    toPgUUID(request.NotificationID),
			OriginalMessageID: toPgUUID(request.OriginalMessageID),
			NewMessageID:      toPgUUID(newMessageID),
			Actor:             request.Actor,
			Reason:            request.Reason,
		}); err != nil {
			return fmt.Errorf("create replay audit: %w", mapError(err))
		}

		result = replay.Result{
			NotificationID:    request.NotificationID,
			OriginalMessageID: request.OriginalMessageID,
			NewMessageID:      newMessageID,
			Channel:           channel,
			Actor:             request.Actor,
			Reason:            request.Reason,
		}

		return nil
	})
	if err != nil {
		return replay.Result{}, fmt.Errorf("replay notification %s: %w", request.NotificationID, err)
	}

	return result, nil
}
