package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

const (
	defaultJanitorInterval       = time.Minute
	defaultStaleClaimAfter       = 5 * time.Minute
	defaultRetentionReplayAudit  = 90 * 24 * time.Hour
	janitorIntervalMustBePos     = "outbox janitor: interval must be positive"
	janitorStaleMustBePos        = "outbox janitor: stale claim duration must be positive"
	janitorReplayRetentionNonNeg = "outbox janitor: replay audit retention must not be negative"
)

// JanitorConfig настраивает очистку outbox, idempotency keys и replay audit.
type JanitorConfig struct {
	Interval             time.Duration
	StaleClaimAfter      time.Duration
	RetentionOutbox      time.Duration
	RetentionReplayAudit time.Duration
	Logger               *slog.Logger
}

// Janitor освобождает зависшие claim и удаляет устаревшие записи.
type Janitor struct {
	repo                 JanitorRepository
	interval             time.Duration
	staleClaimAfter      time.Duration
	retention            time.Duration
	retentionReplayAudit time.Duration
	logger               *slog.Logger

	now func() time.Time
}

// NewJanitor собирает janitor и применяет значения по умолчанию.
func NewJanitor(repo JanitorRepository, cfg JanitorConfig) (*Janitor, error) {
	if repo == nil {
		return nil, errors.New("outbox janitor: repository is required")
	}

	interval := cfg.Interval
	if interval < 0 {
		return nil, errors.New(janitorIntervalMustBePos)
	}
	if interval == 0 {
		interval = defaultJanitorInterval
	}

	staleClaimAfter := cfg.StaleClaimAfter
	if staleClaimAfter < 0 {
		return nil, errors.New(janitorStaleMustBePos)
	}
	if staleClaimAfter == 0 {
		staleClaimAfter = defaultStaleClaimAfter
	}

	if cfg.RetentionOutbox <= 0 {
		return nil, errors.New("outbox janitor: retention must be positive")
	}

	retentionReplayAudit := cfg.RetentionReplayAudit
	if retentionReplayAudit < 0 {
		return nil, errors.New(janitorReplayRetentionNonNeg)
	}
	if retentionReplayAudit == 0 {
		retentionReplayAudit = defaultRetentionReplayAudit
	}

	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	return &Janitor{
		repo:                 repo,
		interval:             interval,
		staleClaimAfter:      staleClaimAfter,
		retention:            cfg.RetentionOutbox,
		retentionReplayAudit: retentionReplayAudit,
		logger:               logger,
		now:                  time.Now,
	}, nil
}

// RunOnce выполняет одну очистку. Если advisory lock занят другим
// экземпляром, результат содержит Locked=false.
func (j *Janitor) RunOnce(ctx context.Context) (JanitorResult, error) {
	now := j.now()
	result, err := j.repo.RunJanitor(
		ctx,
		now.Add(-j.staleClaimAfter),
		now.Add(-j.retention),
		now.Add(-j.retentionReplayAudit),
	)
	if err != nil {
		return JanitorResult{}, fmt.Errorf("run outbox janitor: %w", err)
	}

	if !result.Locked {
		j.logger.Debug("outbox janitor skipped; lock is held by another instance")

		return result, nil
	}

	j.logger.Info(
		"outbox janitor finished",
		"released_claims", result.ReleasedClaims,
		"deleted_published", result.DeletedPublished,
		"deleted_idempotency", result.DeletedIdempotency,
		"deleted_replay_audit", result.DeletedReplayAudit,
	)

	return result, nil
}

// Run выполняет очистку сразу и затем с заданным интервалом до отмены ctx.
// Ошибки логируются и не завершают цикл.
func (j *Janitor) Run(ctx context.Context) error {
	if ctx.Err() != nil {
		return nil
	}

	j.runOnce(ctx)

	ticker := time.NewTicker(j.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			j.runOnce(ctx)
		}
	}
}

// runOnce выполняет очистку и логирует ошибку, не прерывая Run.
func (j *Janitor) runOnce(ctx context.Context) {
	if _, err := j.RunOnce(ctx); err != nil && ctx.Err() == nil {
		j.logger.Error("run outbox janitor", "error", err)
	}
}
