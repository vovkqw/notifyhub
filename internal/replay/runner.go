package replay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"

	"github.com/google/uuid"

	"github.com/vovkqw/notifyhub/internal/notification"
)

// ErrNoMessages возвращается источником, когда сообщений для replay больше нет.
var ErrNoMessages = errors.New("no replay messages")

// Delivery описывает сообщение из DLQ.
type Delivery struct {
	MessageID      uuid.UUID
	NotificationID uuid.UUID
	Channel        notification.Channel
	Attempt        int
	LastError      string
	Redelivered    bool
}

// DeliverySource отдаёт сообщения DLQ и управляет их подтверждением.
type DeliverySource interface {
	Receive(ctx context.Context) (Delivery, error)
	Ack(ctx context.Context) error
	Requeue(ctx context.Context) error
}

// RunnerConfig задаёт параметры пакетного replay.
type RunnerConfig struct {
	Limit          int
	DryRun         bool
	NotificationID uuid.UUID // нулевой UUID = все
	Actor          string
	Reason         string
	Logger         *slog.Logger
	Output         io.Writer
}

// Runner выполняет replay сообщений из источника.
type Runner struct {
	service *Service
	cfg     RunnerConfig
}

// Summary содержит счётчики обработки пакета.
type Summary struct {
	Scanned  int
	Replayed int
	Skipped  int
	Filtered int
	DryRun   int
}

// NewRunner собирает Runner и проверяет конфигурацию.
func NewRunner(service *Service, cfg RunnerConfig) (*Runner, error) {
	if service == nil {
		return nil, errors.New("replay: service is required")
	}
	if cfg.Limit < 1 {
		return nil, fmt.Errorf("replay: limit must be positive, got %d", cfg.Limit)
	}

	cfg.Actor = strings.TrimSpace(cfg.Actor)
	if cfg.Actor == "" {
		return nil, errors.New("replay: actor is required")
	}

	cfg.Reason = strings.TrimSpace(cfg.Reason)
	if cfg.Reason == "" {
		return nil, errors.New("replay: reason is required")
	}

	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	if cfg.Output == nil {
		cfg.Output = io.Discard
	}

	return &Runner{service: service, cfg: cfg}, nil
}

// Run обрабатывает не больше Limit сообщений из source.
func (r *Runner) Run(ctx context.Context, source DeliverySource) (Summary, error) {
	var summary Summary
	if source == nil {
		return summary, errors.New("replay: delivery source is required")
	}

	for summary.Scanned < r.cfg.Limit {
		delivery, err := source.Receive(ctx)
		if errors.Is(err, ErrNoMessages) {
			break
		}
		if err != nil {
			return summary, fmt.Errorf("receive replay message: %w", err)
		}

		summary.Scanned++

		if r.cfg.NotificationID != uuid.Nil && delivery.NotificationID != r.cfg.NotificationID {
			if err := source.Requeue(ctx); err != nil {
				return summary, fmt.Errorf("requeue filtered message %s: %w", delivery.MessageID, err)
			}

			summary.Filtered++
			r.cfg.Logger.InfoContext(ctx, "replay message filtered",
				"notification_id", delivery.NotificationID,
				"message_id", delivery.MessageID,
				"channel", delivery.Channel,
				"attempt", delivery.Attempt,
				"redelivered", delivery.Redelivered,
			)

			continue
		}

		request := Request{
			NotificationID:    delivery.NotificationID,
			OriginalMessageID: delivery.MessageID,
			Channel:           delivery.Channel,
			Actor:             r.cfg.Actor,
			Reason:            r.cfg.Reason,
		}

		if r.cfg.DryRun {
			result, dryRunErr := r.service.DryRun(request)
			if dryRunErr != nil {
				return summary, fmt.Errorf("dry-run notification %s: %w", request.NotificationID, dryRunErr)
			}

			if _, writeErr := fmt.Fprintf(
				r.cfg.Output,
				"dry-run notification_id=%s message_id=%s new_message_id=%s channel=%s attempt=%d actor=%s reason=%s\n",
				result.NotificationID,
				result.OriginalMessageID,
				result.NewMessageID,
				result.Channel,
				delivery.Attempt,
				result.Actor,
				result.Reason,
			); writeErr != nil {
				return summary, fmt.Errorf("write dry-run result: %w", writeErr)
			}

			if err := source.Requeue(ctx); err != nil {
				return summary, fmt.Errorf("requeue dry-run message %s: %w", delivery.MessageID, err)
			}

			summary.DryRun++

			continue
		}

		result, replayErr := r.service.Replay(ctx, request)
		if replayErr != nil {
			if errors.Is(replayErr, ErrNotReplayable) {
				if err := source.Ack(ctx); err != nil {
					return summary, fmt.Errorf("ack skipped message %s: %w", delivery.MessageID, err)
				}

				summary.Skipped++
				r.cfg.Logger.WarnContext(ctx, "replay message skipped",
					"notification_id", delivery.NotificationID,
					"message_id", delivery.MessageID,
					"channel", delivery.Channel,
					"attempt", delivery.Attempt,
					"redelivered", delivery.Redelivered,
				)

				continue
			}

			return summary, replayErr
		}

		if err := source.Ack(ctx); err != nil {
			return summary, fmt.Errorf("ack replayed message %s: %w", delivery.MessageID, err)
		}

		summary.Replayed++
		r.cfg.Logger.InfoContext(ctx, "replay message replayed",
			"notification_id", result.NotificationID,
			"message_id", result.OriginalMessageID,
			"new_message_id", result.NewMessageID,
			"channel", result.Channel,
			"attempt", delivery.Attempt,
			"actor", result.Actor,
			"reason", result.Reason,
		)
	}

	return summary, nil
}
