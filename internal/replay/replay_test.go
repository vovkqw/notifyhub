package replay

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/google/uuid"

	"github.com/vovkqw/notifyhub/internal/notification"
	"github.com/vovkqw/notifyhub/internal/observability"
)

type recordingReplayRepository struct {
	calls        int
	request      Request
	newMessageID uuid.UUID
	result       Result
	err          error
}

func (r *recordingReplayRepository) Replay(
	_ context.Context,
	request Request,
	newMessageID uuid.UUID,
) (Result, error) {
	r.calls++
	r.request = request
	r.newMessageID = newMessageID
	if r.err != nil {
		return Result{}, r.err
	}

	return r.result, nil
}

func TestServiceReplaySuccess(t *testing.T) {
	notificationID := uuid.New()
	originalMessageID := uuid.New()
	newMessageID := uuid.New()
	repo := &recordingReplayRepository{
		result: Result{
			NotificationID:    notificationID,
			OriginalMessageID: originalMessageID,
			NewMessageID:      newMessageID,
			Channel:           notification.ChannelEmail,
			Actor:             "operator",
			Reason:            "provider fixed",
		},
	}

	metrics := observability.NewMetrics()
	service, err := NewService(repo, slog.New(slog.DiscardHandler), WithMetrics(metrics))
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}
	service.newMessageID = func() uuid.UUID { return newMessageID }

	before := replayCounterValue(t, metrics, "success")

	request := Request{
		NotificationID:    notificationID,
		OriginalMessageID: originalMessageID,
		Channel:           notification.ChannelEmail,
		Actor:             " operator ",
		Reason:            " provider fixed ",
	}
	result, err := service.Replay(context.Background(), request)
	if err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	if result != repo.result {
		t.Errorf("Replay() result = %+v, want %+v", result, repo.result)
	}
	if repo.calls != 1 {
		t.Errorf("repository calls = %d, want 1", repo.calls)
	}
	if repo.newMessageID != newMessageID {
		t.Errorf("repository newMessageID = %s, want %s", repo.newMessageID, newMessageID)
	}
	if repo.request.Actor != "operator" || repo.request.Reason != "provider fixed" {
		t.Errorf("repository request = %+v, want trimmed actor and reason", repo.request)
	}
	if got := replayCounterValue(t, metrics, "success") - before; got != 1 {
		t.Errorf("notifyhub_replay_total{result=success} delta = %v, want 1", got)
	}
}

func TestServiceDryRun(t *testing.T) {
	notificationID := uuid.New()
	originalMessageID := uuid.New()
	newMessageID := uuid.New()
	repo := &recordingReplayRepository{}
	metrics := observability.NewMetrics()
	service, err := NewService(repo, slog.New(slog.DiscardHandler), WithMetrics(metrics))
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}

	generated := 0
	service.newMessageID = func() uuid.UUID {
		generated++

		return newMessageID
	}

	before := replayCounterValue(t, metrics, "dry_run")

	result, err := service.DryRun(Request{
		NotificationID:    notificationID,
		OriginalMessageID: originalMessageID,
		Channel:           notification.ChannelWebhook,
		Actor:             "operator",
		Reason:            "check before replay",
	})
	if err != nil {
		t.Fatalf("DryRun() error = %v", err)
	}

	want := Result{
		NotificationID:    notificationID,
		OriginalMessageID: originalMessageID,
		NewMessageID:      newMessageID,
		Channel:           notification.ChannelWebhook,
		Actor:             "operator",
		Reason:            "check before replay",
	}
	if result != want {
		t.Errorf("DryRun() result = %+v, want %+v", result, want)
	}
	if repo.calls != 0 {
		t.Errorf("repository calls = %d, want 0", repo.calls)
	}
	if generated != 1 {
		t.Errorf("newMessageID calls = %d, want 1", generated)
	}
	if got := replayCounterValue(t, metrics, "dry_run") - before; got != 1 {
		t.Errorf("notifyhub_replay_total{result=dry_run} delta = %v, want 1", got)
	}
}

func TestServiceReplayNotReplayable(t *testing.T) {
	repo := &recordingReplayRepository{
		err: fmt.Errorf("reset: %w", ErrNotReplayable),
	}
	metrics := observability.NewMetrics()
	service, err := NewService(repo, slog.New(slog.DiscardHandler), WithMetrics(metrics))
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}

	skippedBefore := replayCounterValue(t, metrics, "skipped")
	successBefore := replayCounterValue(t, metrics, "success")

	_, err = service.Replay(context.Background(), newValidReplayRequest())
	if !errors.Is(err, ErrNotReplayable) {
		t.Fatalf("Replay() error = %v, want ErrNotReplayable", err)
	}
	if got := replayCounterValue(t, metrics, "skipped") - skippedBefore; got != 1 {
		t.Errorf("notifyhub_replay_total{result=skipped} delta = %v, want 1", got)
	}
	if got := replayCounterValue(t, metrics, "success") - successBefore; got != 0 {
		t.Errorf("notifyhub_replay_total{result=success} delta = %v, want 0", got)
	}
}

func TestServiceReplayError(t *testing.T) {
	repoErr := errors.New("database is down")
	repo := &recordingReplayRepository{err: repoErr}
	metrics := observability.NewMetrics()
	service, err := NewService(repo, slog.New(slog.DiscardHandler), WithMetrics(metrics))
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}

	before := replayCounterValue(t, metrics, "error")

	_, err = service.Replay(context.Background(), newValidReplayRequest())
	if !errors.Is(err, repoErr) {
		t.Fatalf("Replay() error = %v, want repository error", err)
	}
	if got := replayCounterValue(t, metrics, "error") - before; got != 1 {
		t.Errorf("notifyhub_replay_total{result=error} delta = %v, want 1", got)
	}
}

func TestNewServiceRejectsNilRepository(t *testing.T) {
	if _, err := NewService(nil, slog.New(slog.DiscardHandler)); err == nil {
		t.Fatal("NewService() error = nil, want validation error")
	}
}

func TestServiceValidation(t *testing.T) {
	valid := newValidReplayRequest()

	tests := []struct {
		name   string
		repo   Repository
		mutate func(*Request)
	}{
		{
			name: "nil repository",
		},
		{
			name: "nil notification ID",
			repo: &recordingReplayRepository{},
			mutate: func(request *Request) {
				request.NotificationID = uuid.Nil
			},
		},
		{
			name: "nil original message ID",
			repo: &recordingReplayRepository{},
			mutate: func(request *Request) {
				request.OriginalMessageID = uuid.Nil
			},
		},
		{
			name: "invalid channel",
			repo: &recordingReplayRepository{},
			mutate: func(request *Request) {
				request.Channel = notification.Channel("sms")
			},
		},
		{
			name: "empty actor",
			repo: &recordingReplayRepository{},
			mutate: func(request *Request) {
				request.Actor = ""
			},
		},
		{
			name: "blank actor",
			repo: &recordingReplayRepository{},
			mutate: func(request *Request) {
				request.Actor = "   "
			},
		},
		{
			name: "empty reason",
			repo: &recordingReplayRepository{},
			mutate: func(request *Request) {
				request.Reason = ""
			},
		},
		{
			name: "blank reason",
			repo: &recordingReplayRepository{},
			mutate: func(request *Request) {
				request.Reason = "   "
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			request := valid
			if test.mutate != nil {
				test.mutate(&request)
			}

			service := &Service{
				repo:         test.repo,
				logger:       slog.New(slog.DiscardHandler),
				newMessageID: uuid.New,
				metrics:      observability.NewMetrics(),
			}

			if _, err := service.Replay(context.Background(), request); err == nil {
				t.Error("Replay() error = nil, want validation error")
			}
			if _, err := service.DryRun(request); err == nil {
				t.Error("DryRun() error = nil, want validation error")
			}
			if repo, ok := test.repo.(*recordingReplayRepository); ok && repo.calls != 0 {
				t.Errorf("repository calls = %d, want 0", repo.calls)
			}
		})
	}
}

func TestServiceNewMessageIDInjection(t *testing.T) {
	repo := &recordingReplayRepository{}
	service, err := NewService(
		repo,
		slog.New(slog.DiscardHandler),
		WithMetrics(observability.NewMetrics()),
	)
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}

	first := uuid.New()
	second := uuid.New()
	generated := []uuid.UUID{first, second}
	calls := 0
	service.newMessageID = func() uuid.UUID {
		id := generated[calls]
		calls++

		return id
	}

	dryRun, err := service.DryRun(newValidReplayRequest())
	if err != nil {
		t.Fatalf("DryRun() error = %v", err)
	}
	if dryRun.NewMessageID != first {
		t.Errorf("DryRun() NewMessageID = %s, want %s", dryRun.NewMessageID, first)
	}

	request := newValidReplayRequest()
	result := Result{
		NotificationID:    request.NotificationID,
		OriginalMessageID: request.OriginalMessageID,
		NewMessageID:      second,
		Channel:           request.Channel,
		Actor:             request.Actor,
		Reason:            request.Reason,
	}
	repo.result = result

	replayed, err := service.Replay(context.Background(), request)
	if err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	if replayed.NewMessageID != second {
		t.Errorf("Replay() NewMessageID = %s, want %s", replayed.NewMessageID, second)
	}
	if repo.newMessageID != second {
		t.Errorf("repository newMessageID = %s, want %s", repo.newMessageID, second)
	}
	if calls != 2 {
		t.Errorf("newMessageID calls = %d, want 2", calls)
	}
}

func newValidReplayRequest() Request {
	return Request{
		NotificationID:    uuid.New(),
		OriginalMessageID: uuid.New(),
		Channel:           notification.ChannelEmail,
		Actor:             "operator",
		Reason:            "manual replay",
	}
}

// replayCounterValue возвращает notifyhub_replay_total для результата.
func replayCounterValue(t *testing.T, metrics *observability.Metrics, result string) float64 {
	t.Helper()

	families, err := metrics.Registry().Gather()
	if err != nil {
		t.Fatalf("Gather() error = %v", err)
	}

	for _, family := range families {
		if family.GetName() != "notifyhub_replay_total" {
			continue
		}
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "result" && label.GetValue() == result {
					return metric.GetCounter().GetValue()
				}
			}
		}
	}

	return 0
}
