package outbox

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type fakeJanitorRepository struct {
	mu sync.Mutex

	result          JanitorResult
	err             error
	calls           int
	staleBefore     time.Time
	publishedBefore time.Time
	replayBefore    time.Time
}

func (r *fakeJanitorRepository) RunJanitor(
	_ context.Context,
	staleBefore, publishedBefore, replayBefore time.Time,
) (JanitorResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.calls++
	r.staleBefore = staleBefore
	r.publishedBefore = publishedBefore
	r.replayBefore = replayBefore

	return r.result, r.err
}

func (r *fakeJanitorRepository) snapshot() (calls int, staleBefore, publishedBefore, replayBefore time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.calls, r.staleBefore, r.publishedBefore, r.replayBefore
}

func TestNewJanitorValidation(t *testing.T) {
	repo := &fakeJanitorRepository{}

	tests := []struct {
		name string
		repo JanitorRepository
		cfg  JanitorConfig
	}{
		{
			name: "nil repository",
			cfg:  JanitorConfig{RetentionOutbox: time.Hour},
		},
		{
			name: "zero retention",
			repo: repo,
			cfg:  JanitorConfig{},
		},
		{
			name: "negative retention",
			repo: repo,
			cfg:  JanitorConfig{RetentionOutbox: -time.Hour},
		},
		{
			name: "negative interval",
			repo: repo,
			cfg:  JanitorConfig{Interval: -time.Minute, RetentionOutbox: time.Hour},
		},
		{
			name: "negative stale claim duration",
			repo: repo,
			cfg:  JanitorConfig{StaleClaimAfter: -time.Minute, RetentionOutbox: time.Hour},
		},
		{
			name: "negative replay audit retention",
			repo: repo,
			cfg:  JanitorConfig{RetentionOutbox: time.Hour, RetentionReplayAudit: -time.Hour},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := NewJanitor(test.repo, test.cfg); err == nil {
				t.Fatal("NewJanitor() error = nil, want validation error")
			}
		})
	}
}

func TestNewJanitorDefaults(t *testing.T) {
	janitor, err := NewJanitor(&fakeJanitorRepository{}, JanitorConfig{RetentionOutbox: 24 * time.Hour})
	if err != nil {
		t.Fatalf("NewJanitor() error = %v", err)
	}

	if janitor.interval != defaultJanitorInterval {
		t.Errorf("interval = %s, want %s", janitor.interval, defaultJanitorInterval)
	}
	if janitor.staleClaimAfter != defaultStaleClaimAfter {
		t.Errorf("staleClaimAfter = %s, want %s", janitor.staleClaimAfter, defaultStaleClaimAfter)
	}
	if janitor.retention != 24*time.Hour {
		t.Errorf("retention = %s, want 24h", janitor.retention)
	}
	if janitor.retentionReplayAudit != defaultRetentionReplayAudit {
		t.Errorf("retentionReplayAudit = %s, want %s", janitor.retentionReplayAudit, defaultRetentionReplayAudit)
	}
	if janitor.logger == nil {
		t.Error("logger = nil, want default logger")
	}
	if janitor.now == nil {
		t.Error("now = nil, want clock")
	}
}

func TestNewJanitorKeepsCustomValues(t *testing.T) {
	logger := discardLogger()
	janitor, err := NewJanitor(&fakeJanitorRepository{}, JanitorConfig{
		Interval:             30 * time.Second,
		StaleClaimAfter:      2 * time.Minute,
		RetentionOutbox:      48 * time.Hour,
		RetentionReplayAudit: 30 * 24 * time.Hour,
		Logger:               logger,
	})
	if err != nil {
		t.Fatalf("NewJanitor() error = %v", err)
	}

	if janitor.interval != 30*time.Second || janitor.staleClaimAfter != 2*time.Minute {
		t.Errorf("custom durations not preserved: %+v", janitor)
	}
	if janitor.retention != 48*time.Hour {
		t.Errorf("retention = %s, want 48h", janitor.retention)
	}
	if janitor.retentionReplayAudit != 30*24*time.Hour {
		t.Errorf("retentionReplayAudit = %s, want 720h", janitor.retentionReplayAudit)
	}
	if janitor.logger != logger {
		t.Error("custom logger not preserved")
	}
}

func TestJanitorRunOnceLocked(t *testing.T) {
	repo := &fakeJanitorRepository{
		result: JanitorResult{
			Locked:             true,
			ReleasedClaims:     2,
			DeletedPublished:   3,
			DeletedIdempotency: 4,
			DeletedReplayAudit: 5,
		},
	}
	janitor, err := NewJanitor(repo, JanitorConfig{
		RetentionOutbox: 24 * time.Hour,
		Logger:          discardLogger(),
	})
	if err != nil {
		t.Fatalf("NewJanitor() error = %v", err)
	}

	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	janitor.now = func() time.Time { return now }

	result, err := janitor.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}
	if result != repo.result {
		t.Errorf("RunOnce() result = %+v, want %+v", result, repo.result)
	}

	calls, staleBefore, publishedBefore, replayBefore := repo.snapshot()
	if calls != 1 {
		t.Errorf("RunJanitor() calls = %d, want 1", calls)
	}
	if want := now.Add(-defaultStaleClaimAfter); !staleBefore.Equal(want) {
		t.Errorf("staleBefore = %s, want %s", staleBefore, want)
	}
	if want := now.Add(-24 * time.Hour); !publishedBefore.Equal(want) {
		t.Errorf("publishedBefore = %s, want %s", publishedBefore, want)
	}
	if want := now.Add(-defaultRetentionReplayAudit); !replayBefore.Equal(want) {
		t.Errorf("replayBefore = %s, want %s", replayBefore, want)
	}
}

func TestJanitorRunOnceNoLock(t *testing.T) {
	repo := &fakeJanitorRepository{result: JanitorResult{Locked: false}}
	janitor, err := NewJanitor(repo, JanitorConfig{
		RetentionOutbox:      48 * time.Hour,
		RetentionReplayAudit: 60 * 24 * time.Hour,
		Logger:               discardLogger(),
	})
	if err != nil {
		t.Fatalf("NewJanitor() error = %v", err)
	}

	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	janitor.now = func() time.Time { return now }

	result, err := janitor.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}
	if result.Locked {
		t.Errorf("RunOnce() result = %+v, want Locked=false", result)
	}

	calls, staleBefore, publishedBefore, replayBefore := repo.snapshot()
	if calls != 1 {
		t.Errorf("RunJanitor() calls = %d, want 1", calls)
	}
	if want := now.Add(-defaultStaleClaimAfter); !staleBefore.Equal(want) {
		t.Errorf("staleBefore = %s, want %s", staleBefore, want)
	}
	if want := now.Add(-48 * time.Hour); !publishedBefore.Equal(want) {
		t.Errorf("publishedBefore = %s, want %s", publishedBefore, want)
	}
	if want := now.Add(-60 * 24 * time.Hour); !replayBefore.Equal(want) {
		t.Errorf("replayBefore = %s, want %s", replayBefore, want)
	}
}

func TestJanitorRunOnceError(t *testing.T) {
	repo := &fakeJanitorRepository{err: errors.New("database is down")}
	janitor, err := NewJanitor(repo, JanitorConfig{
		RetentionOutbox: time.Hour,
		Logger:          discardLogger(),
	})
	if err != nil {
		t.Fatalf("NewJanitor() error = %v", err)
	}

	if _, err := janitor.RunOnce(context.Background()); err == nil {
		t.Fatal("RunOnce() error = nil, want repository error")
	}
}

func TestJanitorRunCallsImmediatelyAndStops(t *testing.T) {
	repo := &fakeJanitorRepository{}
	janitor, err := NewJanitor(repo, JanitorConfig{
		Interval:        time.Hour,
		RetentionOutbox: time.Hour,
		Logger:          discardLogger(),
	})
	if err != nil {
		t.Fatalf("NewJanitor() error = %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- janitor.Run(ctx)
	}()

	deadline := time.Now().Add(time.Second)
	for {
		calls, _, _, _ := repo.snapshot()
		if calls > 0 {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatal("Run() did not execute the janitor immediately")
		}
		time.Sleep(time.Millisecond)
	}

	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Errorf("Run() error = %v, want nil", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run() did not stop after context cancellation")
	}

	if calls, _, _, _ := repo.snapshot(); calls != 1 {
		t.Errorf("RunJanitor() calls = %d, want 1", calls)
	}
}
