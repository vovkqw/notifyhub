package outbox

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/vovkqw/notifyhub/internal/observability"
)

// StatsReporterConfig настраивает независимое обновление gauge outbox.
type StatsReporterConfig struct {
	Interval time.Duration
	Logger   *slog.Logger
}

// StatsReporter обновляет метрики outbox даже без соединения с брокером.
// Relay не работает во время переподключения, поэтому его статистика
// замирает; отдельный reporter не даёт gauge устареть и пропустить lag.
type StatsReporter struct {
	repo     Repository
	metrics  *observability.Metrics
	logger   *slog.Logger
	interval time.Duration
}

// NewStatsReporter собирает reporter и применяет значения по умолчанию.
func NewStatsReporter(repo Repository, metrics *observability.Metrics, cfg StatsReporterConfig) (*StatsReporter, error) {
	if repo == nil {
		return nil, errors.New("outbox stats: repository is required")
	}

	interval := cfg.Interval
	if interval < 0 {
		return nil, errors.New("outbox stats: interval must be positive")
	}
	if interval == 0 {
		interval = defaultStatsInterval
	}

	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	return &StatsReporter{
		repo:     repo,
		metrics:  metrics,
		logger:   logger,
		interval: interval,
	}, nil
}

// Run обновляет статистику сразу и затем с заданным интервалом до отмены ctx.
func (r *StatsReporter) Run(ctx context.Context) error {
	r.refresh(ctx)

	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			r.refresh(ctx)
		}
	}
}

func (r *StatsReporter) refresh(ctx context.Context) {
	stats, err := r.repo.Stats(ctx)
	if err != nil {
		if ctx.Err() == nil {
			r.logger.Error("update outbox stats", "error", err)
		}
		return
	}

	r.metrics.SetOutboxStats(stats.Pending, stats.OldestAge)
}
