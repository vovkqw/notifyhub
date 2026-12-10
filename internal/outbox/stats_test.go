package outbox

import (
	"context"
	"testing"
	"time"

	"github.com/vovkqw/notifyhub/internal/observability"
)

func TestStatsReporterRefresh(t *testing.T) {
	repo := &fakeRelayRepository{
		stats: Stats{Pending: 7, OldestAge: 42 * time.Second},
	}
	metrics := observability.NewMetrics()

	reporter, err := NewStatsReporter(repo, metrics, StatsReporterConfig{})
	if err != nil {
		t.Fatalf("NewStatsReporter() error = %v", err)
	}

	reporter.refresh(context.Background())

	families := gatherMetricFamilies(t, metrics.Registry())
	if got := gaugeValue(t, families, "notifyhub_outbox_pending"); got != 7 {
		t.Errorf("notifyhub_outbox_pending = %v, want 7", got)
	}
	if got := gaugeValue(t, families, "notifyhub_outbox_oldest_age_seconds"); got != 42 {
		t.Errorf("notifyhub_outbox_oldest_age_seconds = %v, want 42", got)
	}
}

func TestStatsReporterRunRefreshesImmediately(t *testing.T) {
	repo := &fakeRelayRepository{
		stats: Stats{Pending: 3, OldestAge: 5 * time.Second},
	}
	metrics := observability.NewMetrics()

	reporter, err := NewStatsReporter(repo, metrics, StatsReporterConfig{
		Interval: time.Hour,
	})
	if err != nil {
		t.Fatalf("NewStatsReporter() error = %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- reporter.Run(ctx)
	}()

	deadline := time.Now().Add(time.Second)
	for {
		repo.mu.Lock()
		calls := repo.statsCalls
		repo.mu.Unlock()
		if calls > 0 {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatal("StatsReporter did not call Stats()")
		}
		time.Sleep(time.Millisecond)
	}

	cancel()
	if runErr := <-done; runErr != nil {
		t.Fatalf("Run() error = %v", runErr)
	}

	families := gatherMetricFamilies(t, metrics.Registry())
	if got := gaugeValue(t, families, "notifyhub_outbox_pending"); got != 3 {
		t.Errorf("notifyhub_outbox_pending = %v, want 3", got)
	}
}

func TestNewStatsReporterValidation(t *testing.T) {
	metrics := observability.NewMetrics()

	if _, err := NewStatsReporter(nil, metrics, StatsReporterConfig{}); err == nil {
		t.Fatal("NewStatsReporter() with nil repository returned nil error")
	}
	if _, err := NewStatsReporter(&fakeRelayRepository{}, metrics, StatsReporterConfig{
		Interval: -time.Second,
	}); err == nil {
		t.Fatal("NewStatsReporter() with negative interval returned nil error")
	}
}
