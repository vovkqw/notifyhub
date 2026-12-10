// Package replay реализует операторский возврат уведомлений в доставку.
package replay

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/google/uuid"

	"github.com/vovkqw/notifyhub/internal/notification"
	"github.com/vovkqw/notifyhub/internal/observability"
)

// ErrNotReplayable возвращается, если уведомление нельзя вернуть в доставку.
var ErrNotReplayable = errors.New("notification is not replayable")

// Request описывает запрос на replay уведомления.
type Request struct {
	NotificationID    uuid.UUID
	OriginalMessageID uuid.UUID
	Channel           notification.Channel
	Actor             string
	Reason            string
}

// Result описывает итог replay уведомления.
type Result struct {
	NotificationID    uuid.UUID
	OriginalMessageID uuid.UUID
	NewMessageID      uuid.UUID
	Channel           notification.Channel
	Actor             string
	Reason            string
}

// Repository возвращает уведомление в доставку и пишет audit.
type Repository interface {
	Replay(ctx context.Context, request Request, newMessageID uuid.UUID) (Result, error)
}

// Service выполняет replay и dry-run с валидацией запроса.
type Service struct {
	repo         Repository
	logger       *slog.Logger
	newMessageID func() uuid.UUID
	metrics      *observability.Metrics
}

// Option настраивает Service при создании.
type Option func(*Service)

// WithMetrics задаёт общие метрики приложения.
// nil отключает учёт метрик.
func WithMetrics(metrics *observability.Metrics) Option {
	return func(s *Service) {
		s.metrics = metrics
	}
}

// NewService собирает Service поверх repo.
func NewService(repo Repository, logger *slog.Logger, opts ...Option) (*Service, error) {
	if repo == nil {
		return nil, errors.New("replay: repository is required")
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	service := &Service{
		repo:         repo,
		logger:       logger,
		newMessageID: uuid.New,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(service)
		}
	}

	return service, nil
}

// Replay возвращает уведомление в доставку через репозиторий.
func (s *Service) Replay(ctx context.Context, request Request) (Result, error) {
	request, err := s.validate(request)
	if err != nil {
		return Result{}, err
	}

	newMessageID := s.newMessageID()
	result, err := s.repo.Replay(ctx, request, newMessageID)
	if err != nil {
		if errors.Is(err, ErrNotReplayable) {
			s.observe("skipped")
			s.logger.Warn(
				"replay skipped",
				"notification_id", request.NotificationID,
				"message_id", request.OriginalMessageID,
				"actor", request.Actor,
				"reason", request.Reason,
			)

			return Result{}, fmt.Errorf("replay notification %s: %w", request.NotificationID, err)
		}

		s.observe("error")
		s.logger.Error(
			"replay failed",
			"notification_id", request.NotificationID,
			"message_id", request.OriginalMessageID,
			"actor", request.Actor,
			"reason", request.Reason,
		)

		return Result{}, fmt.Errorf("replay notification %s: %w", request.NotificationID, err)
	}

	s.observe("success")
	s.logger.Info(
		"replay completed",
		"notification_id", result.NotificationID,
		"message_id", result.OriginalMessageID,
		"new_message_id", result.NewMessageID,
		"actor", result.Actor,
		"reason", result.Reason,
	)

	return result, nil
}

// DryRun проверяет запрос и возвращает план replay без обращения к БД.
func (s *Service) DryRun(request Request) (Result, error) {
	request, err := s.validate(request)
	if err != nil {
		return Result{}, err
	}

	result := Result{
		NotificationID:    request.NotificationID,
		OriginalMessageID: request.OriginalMessageID,
		NewMessageID:      s.newMessageID(),
		Channel:           request.Channel,
		Actor:             request.Actor,
		Reason:            request.Reason,
	}

	s.observe("dry_run")
	s.logger.Info(
		"replay dry run",
		"notification_id", result.NotificationID,
		"message_id", result.OriginalMessageID,
		"new_message_id", result.NewMessageID,
		"actor", result.Actor,
		"reason", result.Reason,
	)

	return result, nil
}

// validate проверяет запрос и нормализует actor и reason.
func (s *Service) validate(request Request) (Request, error) {
	if s.repo == nil {
		return Request{}, errors.New("replay: repository is required")
	}
	if request.NotificationID == uuid.Nil {
		return Request{}, errors.New("replay: notification ID is required")
	}
	if request.OriginalMessageID == uuid.Nil {
		return Request{}, errors.New("replay: original message ID is required")
	}
	if !request.Channel.Valid() {
		return Request{}, fmt.Errorf("replay: invalid channel %q", request.Channel)
	}

	request.Actor = strings.TrimSpace(request.Actor)
	if request.Actor == "" {
		return Request{}, errors.New("replay: actor is required")
	}

	request.Reason = strings.TrimSpace(request.Reason)
	if request.Reason == "" {
		return Request{}, errors.New("replay: reason is required")
	}

	return request, nil
}

// observe увеличивает общий счётчик replay для результата.
func (s *Service) observe(result string) {
	s.metrics.IncReplay(result)
}
