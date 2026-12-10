// Package outbox описывает контракты relay и janitor для очереди outbox.
package outbox

import (
	"context"
	"time"

	"github.com/vovkqw/notifyhub/internal/notification"
)

// Stats - состояние очереди outbox.
type Stats struct {
	Pending   int64
	OldestAge time.Duration
}

// JanitorResult - итог одного запуска janitor.
type JanitorResult struct {
	Locked             bool
	ReleasedClaims     int64
	DeletedPublished   int64
	DeletedIdempotency int64
	DeletedReplayAudit int64
}

// Repository - контракт outbox relay.
type Repository interface {
	Claim(ctx context.Context, relayID string, limit int) ([]notification.OutboxEvent, error)
	MarkPublished(ctx context.Context, event notification.OutboxEvent) error
	MarkFailed(ctx context.Context, id int64, lastError string, availableAt time.Time) error
	Stats(ctx context.Context) (Stats, error)
}

// JanitorRepository - контракт очистки outbox, идемпотентности и replay audit.
type JanitorRepository interface {
	RunJanitor(ctx context.Context, staleBefore, publishedBefore, replayBefore time.Time) (JanitorResult, error)
}
