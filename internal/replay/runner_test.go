package replay

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/vovkqw/notifyhub/internal/notification"
)

type eventRecorder struct {
	events []string
}

func (r *eventRecorder) add(event string) {
	r.events = append(r.events, event)
}

type fakeDeliverySource struct {
	deliveries []Delivery
	receiveErr error
	ackErr     error
	requeueErr error

	receives int
	acks     int
	requeues int

	recorder *eventRecorder
}

func (s *fakeDeliverySource) Receive(ctx context.Context) (Delivery, error) {
	if err := ctx.Err(); err != nil {
		return Delivery{}, err
	}
	if s.receives >= len(s.deliveries) {
		if s.receiveErr != nil {
			return Delivery{}, s.receiveErr
		}

		return Delivery{}, ErrNoMessages
	}

	delivery := s.deliveries[s.receives]
	s.receives++
	if s.recorder != nil {
		s.recorder.add("receive")
	}

	return delivery, nil
}

func (s *fakeDeliverySource) Ack(context.Context) error {
	s.acks++
	if s.recorder != nil {
		s.recorder.add("ack")
	}

	return s.ackErr
}

func (s *fakeDeliverySource) Requeue(context.Context) error {
	s.requeues++
	if s.recorder != nil {
		s.recorder.add("requeue")
	}

	return s.requeueErr
}

type fakeReplayRepository struct {
	calls        int
	request      Request
	newMessageID uuid.UUID
	result       Result
	err          error
	recorder     *eventRecorder
}

func (r *fakeReplayRepository) Replay(
	_ context.Context,
	request Request,
	newMessageID uuid.UUID,
) (Result, error) {
	r.calls++
	r.request = request
	r.newMessageID = newMessageID
	if r.recorder != nil {
		r.recorder.add("repo")
	}
	if r.err != nil {
		return Result{}, r.err
	}
	if r.result != (Result{}) {
		return r.result, nil
	}

	return Result{
		NotificationID:    request.NotificationID,
		OriginalMessageID: request.OriginalMessageID,
		NewMessageID:      newMessageID,
		Channel:           request.Channel,
		Actor:             request.Actor,
		Reason:            request.Reason,
	}, nil
}

func TestRunnerDryRun(t *testing.T) {
	delivery := testDelivery()
	repo := &fakeReplayRepository{}
	source := &fakeDeliverySource{deliveries: []Delivery{delivery}}
	var output bytes.Buffer

	runner := newTestRunner(t, repo, RunnerConfig{
		Limit:  1,
		DryRun: true,
		Actor:  "operator",
		Reason: "check before replay",
		Output: &output,
	})

	summary, err := runner.Run(context.Background(), source)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	if repo.calls != 0 {
		t.Errorf("repository calls = %d, want 0", repo.calls)
	}
	if source.acks != 0 {
		t.Errorf("Ack calls = %d, want 0", source.acks)
	}
	if source.requeues != 1 {
		t.Errorf("Requeue calls = %d, want 1", source.requeues)
	}
	if summary.DryRun != 1 || summary.Scanned != 1 || summary.Replayed != 0 {
		t.Errorf("summary = %+v, want dry_run=1 scanned=1", summary)
	}

	line := output.String()
	for _, want := range []string{
		"dry-run",
		"notification_id=" + delivery.NotificationID.String(),
		"message_id=" + delivery.MessageID.String(),
		"new_message_id=",
		"channel=" + string(delivery.Channel),
		"attempt=3",
		"actor=operator",
		"reason=check before replay",
	} {
		if !strings.Contains(line, want) {
			t.Errorf("dry-run output %q does not contain %q", line, want)
		}
	}
}

func TestRunnerReplaySuccess(t *testing.T) {
	delivery := testDelivery()
	recorder := &eventRecorder{}
	repo := &fakeReplayRepository{recorder: recorder}
	source := &fakeDeliverySource{
		deliveries: []Delivery{delivery},
		recorder:   recorder,
	}

	runner := newTestRunner(t, repo, RunnerConfig{
		Limit:  1,
		Actor:  " operator ",
		Reason: " provider fixed ",
	})

	summary, err := runner.Run(context.Background(), source)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	if summary.Replayed != 1 || summary.Scanned != 1 {
		t.Errorf("summary = %+v, want replayed=1 scanned=1", summary)
	}
	if repo.calls != 1 {
		t.Errorf("repository calls = %d, want 1", repo.calls)
	}
	if repo.request.NotificationID != delivery.NotificationID {
		t.Errorf("repository notification ID = %s, want %s", repo.request.NotificationID, delivery.NotificationID)
	}
	if repo.request.OriginalMessageID != delivery.MessageID {
		t.Errorf("repository message ID = %s, want %s", repo.request.OriginalMessageID, delivery.MessageID)
	}
	if repo.request.Channel != delivery.Channel {
		t.Errorf("repository channel = %q, want %q", repo.request.Channel, delivery.Channel)
	}
	if repo.request.Actor != "operator" || repo.request.Reason != "provider fixed" {
		t.Errorf("repository request = %+v, want trimmed actor and reason", repo.request)
	}
	if repo.newMessageID == uuid.Nil {
		t.Error("repository new message ID is nil")
	}
	if source.acks != 1 || source.requeues != 0 {
		t.Errorf("Ack/Requeue calls = %d/%d, want 1/0", source.acks, source.requeues)
	}

	wantEvents := []string{"receive", "repo", "ack"}
	if !slices.Equal(recorder.events, wantEvents) {
		t.Errorf("events = %v, want %v", recorder.events, wantEvents)
	}
}

func TestRunnerReplayNotReplayable(t *testing.T) {
	delivery := testDelivery()
	recorder := &eventRecorder{}
	repo := &fakeReplayRepository{
		err:      fmt.Errorf("reset: %w", ErrNotReplayable),
		recorder: recorder,
	}
	source := &fakeDeliverySource{
		deliveries: []Delivery{delivery},
		recorder:   recorder,
	}

	summary, err := newTestRunner(t, repo, RunnerConfig{
		Limit:  1,
		Actor:  "operator",
		Reason: "manual replay",
	}).Run(context.Background(), source)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	if summary.Skipped != 1 || summary.Replayed != 0 {
		t.Errorf("summary = %+v, want skipped=1 replayed=0", summary)
	}
	if source.acks != 1 || source.requeues != 0 {
		t.Errorf("Ack/Requeue calls = %d/%d, want 1/0", source.acks, source.requeues)
	}

	wantEvents := []string{"receive", "repo", "ack"}
	if !slices.Equal(recorder.events, wantEvents) {
		t.Errorf("events = %v, want %v", recorder.events, wantEvents)
	}
}

func TestRunnerReplayErrorDoesNotAck(t *testing.T) {
	repoErr := errors.New("database is down")
	recorder := &eventRecorder{}
	repo := &fakeReplayRepository{err: repoErr, recorder: recorder}
	source := &fakeDeliverySource{
		deliveries: []Delivery{testDelivery()},
		recorder:   recorder,
	}

	summary, err := newTestRunner(t, repo, RunnerConfig{
		Limit:  1,
		Actor:  "operator",
		Reason: "manual replay",
	}).Run(context.Background(), source)
	if !errors.Is(err, repoErr) {
		t.Fatalf("Run() error = %v, want repository error", err)
	}

	if summary.Scanned != 1 || summary.Replayed != 0 {
		t.Errorf("summary = %+v, want scanned=1 replayed=0", summary)
	}
	if source.acks != 0 || source.requeues != 0 {
		t.Errorf("Ack/Requeue calls = %d/%d, want 0/0", source.acks, source.requeues)
	}

	wantEvents := []string{"receive", "repo"}
	if !slices.Equal(recorder.events, wantEvents) {
		t.Errorf("events = %v, want %v", recorder.events, wantEvents)
	}
}

func TestRunnerFilterMismatchRequeues(t *testing.T) {
	delivery := testDelivery()
	recorder := &eventRecorder{}
	repo := &fakeReplayRepository{recorder: recorder}
	source := &fakeDeliverySource{
		deliveries: []Delivery{delivery},
		recorder:   recorder,
	}

	summary, err := newTestRunner(t, repo, RunnerConfig{
		Limit:          1,
		NotificationID: uuid.New(),
		Actor:          "operator",
		Reason:         "manual replay",
	}).Run(context.Background(), source)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	if summary.Scanned != 1 || summary.Filtered != 1 {
		t.Errorf("summary = %+v, want scanned=1 filtered=1", summary)
	}
	if repo.calls != 0 {
		t.Errorf("repository calls = %d, want 0", repo.calls)
	}
	if source.acks != 0 || source.requeues != 1 {
		t.Errorf("Ack/Requeue calls = %d/%d, want 0/1", source.acks, source.requeues)
	}

	wantEvents := []string{"receive", "requeue"}
	if !slices.Equal(recorder.events, wantEvents) {
		t.Errorf("events = %v, want %v", recorder.events, wantEvents)
	}
}

func TestRunnerLimitStopsReceiving(t *testing.T) {
	repo := &fakeReplayRepository{}
	source := &fakeDeliverySource{
		deliveries: []Delivery{testDelivery(), testDelivery(), testDelivery()},
	}

	summary, err := newTestRunner(t, repo, RunnerConfig{
		Limit:  2,
		Actor:  "operator",
		Reason: "manual replay",
	}).Run(context.Background(), source)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	if summary.Scanned != 2 || summary.Replayed != 2 {
		t.Errorf("summary = %+v, want scanned=2 replayed=2", summary)
	}
	if source.receives != 2 {
		t.Errorf("Receive calls = %d, want 2", source.receives)
	}
	if repo.calls != 2 {
		t.Errorf("repository calls = %d, want 2", repo.calls)
	}
	if source.acks != 2 {
		t.Errorf("Ack calls = %d, want 2", source.acks)
	}
}

func TestRunnerNoMessages(t *testing.T) {
	repo := &fakeReplayRepository{}
	source := &fakeDeliverySource{}

	summary, err := newTestRunner(t, repo, RunnerConfig{
		Limit:  1,
		Actor:  "operator",
		Reason: "manual replay",
	}).Run(context.Background(), source)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	if summary != (Summary{}) {
		t.Errorf("summary = %+v, want zero summary", summary)
	}
	if repo.calls != 0 || source.acks != 0 || source.requeues != 0 {
		t.Errorf(
			"repository/Ack/Requeue calls = %d/%d/%d, want 0/0/0",
			repo.calls,
			source.acks,
			source.requeues,
		)
	}
}

func TestRunnerAckErrorReturned(t *testing.T) {
	ackErr := errors.New("ack failed")
	repo := &fakeReplayRepository{}
	source := &fakeDeliverySource{
		deliveries: []Delivery{testDelivery()},
		ackErr:     ackErr,
	}

	summary, err := newTestRunner(t, repo, RunnerConfig{
		Limit:  1,
		Actor:  "operator",
		Reason: "manual replay",
	}).Run(context.Background(), source)
	if !errors.Is(err, ackErr) {
		t.Fatalf("Run() error = %v, want ack error", err)
	}

	if summary.Scanned != 1 {
		t.Errorf("summary = %+v, want scanned=1", summary)
	}
	if source.acks != 1 {
		t.Errorf("Ack calls = %d, want 1", source.acks)
	}
}

func TestRunnerRequeueErrorReturned(t *testing.T) {
	requeueErr := errors.New("requeue failed")
	repo := &fakeReplayRepository{}
	source := &fakeDeliverySource{
		deliveries: []Delivery{testDelivery()},
		requeueErr: requeueErr,
	}

	summary, err := newTestRunner(t, repo, RunnerConfig{
		Limit:          1,
		DryRun:         true,
		NotificationID: uuid.New(),
		Actor:          "operator",
		Reason:         "manual replay",
	}).Run(context.Background(), source)
	if !errors.Is(err, requeueErr) {
		t.Fatalf("Run() error = %v, want requeue error", err)
	}

	if summary.Scanned != 1 || summary.Filtered != 0 {
		t.Errorf("summary = %+v, want scanned=1 filtered=0", summary)
	}
	if source.requeues != 1 {
		t.Errorf("Requeue calls = %d, want 1", source.requeues)
	}
}

func TestRunnerRunRejectsNilSource(t *testing.T) {
	repo := &fakeReplayRepository{}
	runner := newTestRunner(t, repo, validRunnerConfig())

	summary, err := runner.Run(context.Background(), nil)
	if err == nil {
		t.Fatal("Run() error = nil, want validation error")
	}
	if summary != (Summary{}) {
		t.Errorf("summary = %+v, want zero summary", summary)
	}
}

func TestNewRunnerValidation(t *testing.T) {
	service := newTestService(t, &fakeReplayRepository{})

	tests := []struct {
		name      string
		service   *Service
		configure func(*RunnerConfig)
	}{
		{
			name:    "nil service",
			service: nil,
		},
		{
			name:    "zero limit",
			service: service,
			configure: func(cfg *RunnerConfig) {
				cfg.Limit = 0
			},
		},
		{
			name:    "negative limit",
			service: service,
			configure: func(cfg *RunnerConfig) {
				cfg.Limit = -1
			},
		},
		{
			name:    "empty actor",
			service: service,
			configure: func(cfg *RunnerConfig) {
				cfg.Actor = ""
			},
		},
		{
			name:    "blank actor",
			service: service,
			configure: func(cfg *RunnerConfig) {
				cfg.Actor = "   "
			},
		},
		{
			name:    "empty reason",
			service: service,
			configure: func(cfg *RunnerConfig) {
				cfg.Reason = ""
			},
		},
		{
			name:    "blank reason",
			service: service,
			configure: func(cfg *RunnerConfig) {
				cfg.Reason = "   "
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := validRunnerConfig()
			if test.configure != nil {
				test.configure(&cfg)
			}

			if _, err := NewRunner(test.service, cfg); err == nil {
				t.Fatal("NewRunner() error = nil, want validation error")
			}
		})
	}
}

func newTestRunner(t *testing.T, repo Repository, cfg RunnerConfig) *Runner {
	t.Helper()

	service, err := NewService(repo, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}

	runner, err := NewRunner(service, cfg)
	if err != nil {
		t.Fatalf("NewRunner() error = %v", err)
	}

	return runner
}

func newTestService(t *testing.T, repo Repository) *Service {
	t.Helper()

	service, err := NewService(repo, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}

	return service
}

func validRunnerConfig() RunnerConfig {
	return RunnerConfig{
		Limit:  1,
		Actor:  "operator",
		Reason: "manual replay",
	}
}

func testDelivery() Delivery {
	return Delivery{
		MessageID:      uuid.New(),
		NotificationID: uuid.New(),
		Channel:        notification.ChannelEmail,
		Attempt:        3,
		LastError:      "smtp: timeout",
		Redelivered:    true,
	}
}
