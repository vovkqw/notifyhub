package api

import (
	"context"
	"errors"
	"testing"
	"time"

	notifyv1 "github.com/vovkqw/notifyhub/gen/notify/v1"
	"github.com/vovkqw/notifyhub/internal/notification"
	"google.golang.org/grpc/codes"
)

func TestNotificationChannelFromProto(t *testing.T) {
	email := notification.ChannelEmail
	webhook := notification.ChannelWebhook

	tests := []struct {
		name  string
		input notifyv1.Channel
		want  *notification.Channel
	}{
		{name: "unspecified", input: notifyv1.Channel_CHANNEL_UNSPECIFIED, want: nil},
		{name: "email", input: notifyv1.Channel_CHANNEL_EMAIL, want: &email},
		{name: "webhook", input: notifyv1.Channel_CHANNEL_WEBHOOK, want: &webhook},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := notificationChannelFromProto(tt.input)
			if err != nil {
				t.Fatalf("notificationChannelFromProto() error = %v", err)
			}
			if tt.want == nil {
				if got != nil {
					t.Fatalf("notificationChannelFromProto() = %q, want nil", *got)
				}
				return
			}
			if got == nil || *got != *tt.want {
				t.Fatalf("notificationChannelFromProto() = %v, want %q", got, *tt.want)
			}
		})
	}

	t.Run("unknown", func(t *testing.T) {
		_, err := notificationChannelFromProto(notifyv1.Channel(99))
		if !errors.Is(err, notification.ErrInvalidArgument) {
			t.Fatalf("error = %v, want ErrInvalidArgument", err)
		}
	})
}

func TestNotificationStatusFromProto(t *testing.T) {
	tests := []struct {
		name  string
		input notifyv1.Status
		want  *notification.Status
	}{
		{name: "unspecified", input: notifyv1.Status_STATUS_UNSPECIFIED, want: nil},
		{name: "pending", input: notifyv1.Status_STATUS_PENDING, want: statusPointer(notification.StatusPending)},
		{name: "scheduled", input: notifyv1.Status_STATUS_SCHEDULED, want: statusPointer(notification.StatusScheduled)},
		{name: "retrying", input: notifyv1.Status_STATUS_RETRYING, want: statusPointer(notification.StatusRetrying)},
		{name: "delivered", input: notifyv1.Status_STATUS_DELIVERED, want: statusPointer(notification.StatusDelivered)},
		{name: "failed", input: notifyv1.Status_STATUS_FAILED, want: statusPointer(notification.StatusFailed)},
		{name: "dead", input: notifyv1.Status_STATUS_DEAD, want: statusPointer(notification.StatusDead)},
		{name: "canceled", input: notifyv1.Status_STATUS_CANCELED, want: statusPointer(notification.StatusCanceled)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := notificationStatusFromProto(tt.input)
			if err != nil {
				t.Fatalf("notificationStatusFromProto() error = %v", err)
			}
			if tt.want == nil {
				if got != nil {
					t.Fatalf("notificationStatusFromProto() = %q, want nil", *got)
				}
				return
			}
			if got == nil || *got != *tt.want {
				t.Fatalf("notificationStatusFromProto() = %v, want %q", got, *tt.want)
			}
		})
	}

	t.Run("unknown", func(t *testing.T) {
		_, err := notificationStatusFromProto(notifyv1.Status(99))
		if !errors.Is(err, notification.ErrInvalidArgument) {
			t.Fatalf("error = %v, want ErrInvalidArgument", err)
		}
	})
}

func TestAttemptOutcomeToProto(t *testing.T) {
	tests := []struct {
		name  string
		input notification.Outcome
		want  notifyv1.AttemptOutcome
	}{
		{
			name:  "success",
			input: notification.OutcomeSuccess,
			want:  notifyv1.AttemptOutcome_ATTEMPT_OUTCOME_SUCCESS,
		},
		{
			name:  "transient error",
			input: notification.OutcomeTransientError,
			want:  notifyv1.AttemptOutcome_ATTEMPT_OUTCOME_TRANSIENT_ERROR,
		},
		{
			name:  "permanent error",
			input: notification.OutcomePermanentError,
			want:  notifyv1.AttemptOutcome_ATTEMPT_OUTCOME_PERMANENT_ERROR,
		},
		{
			name:  "canceled",
			input: notification.OutcomeCanceled,
			want:  notifyv1.AttemptOutcome_ATTEMPT_OUTCOME_CANCELED,
		},
		{
			name:  "unknown",
			input: notification.Outcome("unknown"),
			want:  notifyv1.AttemptOutcome_ATTEMPT_OUTCOME_UNSPECIFIED,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := attemptOutcomeToProto(tt.input); got != tt.want {
				t.Fatalf("attemptOutcomeToProto(%q) = %s, want %s", tt.input, got, tt.want)
			}
		})
	}
}

func TestAttemptsToProto(t *testing.T) {
	startedAt := time.Date(2026, time.December, 9, 12, 30, 0, 0, time.UTC)
	finishedAt := startedAt.Add(1500 * time.Millisecond)
	providerStatus := int32(201)
	durationMS := int32(1500)
	errorText := "provider timeout"

	attempts := []notification.Attempt{
		{
			AttemptNo:      1,
			Outcome:        notification.OutcomeSuccess,
			ProviderStatus: &providerStatus,
			Error:          &errorText,
			DurationMS:     &durationMS,
			StartedAt:      startedAt,
			FinishedAt:     &finishedAt,
		},
		{
			AttemptNo: 2,
			Outcome:   notification.OutcomeTransientError,
			StartedAt: startedAt,
		},
	}

	got := attemptsToProto(attempts)
	if len(got) != len(attempts) {
		t.Fatalf("attemptsToProto() length = %d, want %d", len(got), len(attempts))
	}

	first := got[0]
	if first.GetAttemptNo() != 1 {
		t.Errorf("first attempt_no = %d, want 1", first.GetAttemptNo())
	}
	if first.GetOutcome() != notifyv1.AttemptOutcome_ATTEMPT_OUTCOME_SUCCESS {
		t.Errorf("first outcome = %s, want ATTEMPT_OUTCOME_SUCCESS", first.GetOutcome())
	}
	if first.GetProviderStatus() != providerStatus {
		t.Errorf("first provider_status = %d, want %d", first.GetProviderStatus(), providerStatus)
	}
	if first.GetError() != errorText {
		t.Errorf("first error = %q, want %q", first.GetError(), errorText)
	}
	if first.GetDurationMs() != durationMS {
		t.Errorf("first duration_ms = %d, want %d", first.GetDurationMs(), durationMS)
	}
	if !first.GetStartedAt().AsTime().Equal(startedAt) {
		t.Errorf("first started_at = %s, want %s", first.GetStartedAt().AsTime(), startedAt)
	}
	if !first.GetFinishedAt().AsTime().Equal(finishedAt) {
		t.Errorf("first finished_at = %s, want %s", first.GetFinishedAt().AsTime(), finishedAt)
	}

	second := got[1]
	if second.GetAttemptNo() != 2 {
		t.Errorf("second attempt_no = %d, want 2", second.GetAttemptNo())
	}
	if second.GetOutcome() != notifyv1.AttemptOutcome_ATTEMPT_OUTCOME_TRANSIENT_ERROR {
		t.Errorf("second outcome = %s, want ATTEMPT_OUTCOME_TRANSIENT_ERROR", second.GetOutcome())
	}
	if second.GetProviderStatus() != 0 {
		t.Errorf("second provider_status = %d, want 0", second.GetProviderStatus())
	}
	if second.GetError() != "" {
		t.Errorf("second error = %q, want empty", second.GetError())
	}
	if second.GetDurationMs() != 0 {
		t.Errorf("second duration_ms = %d, want 0", second.GetDurationMs())
	}
	if second.GetStartedAt() == nil || !second.GetStartedAt().AsTime().Equal(startedAt) {
		t.Errorf("second started_at = %v, want %s", second.GetStartedAt(), startedAt)
	}
	if second.GetFinishedAt() != nil {
		t.Errorf("second finished_at = %v, want nil", second.GetFinishedAt())
	}
}

func TestNotificationStatusError(t *testing.T) {
	tests := []struct {
		name   string
		err    error
		code   codes.Code
		reason string
	}{
		{
			name:   "not found",
			err:    notification.ErrNotFound,
			code:   codes.NotFound,
			reason: reasonNotFound,
		},
		{
			name:   "invalid state",
			err:    notification.ErrInvalidState,
			code:   codes.FailedPrecondition,
			reason: reasonInvalidState,
		},
		{
			name:   "invalid argument",
			err:    notification.ErrInvalidArgument,
			code:   codes.InvalidArgument,
			reason: reasonInvalidArgument,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			requireStatus(t, notificationStatusError(tt.err), tt.code, tt.reason)
		})
	}
}

func TestGetNotificationRejectsInvalidID(t *testing.T) {
	handler := newNotificationHandler(nil)
	tests := []struct {
		name string
		id   string
	}{
		{name: "empty", id: ""},
		{name: "malformed", id: "not-a-uuid"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := handler.GetNotification(
				context.Background(),
				&notifyv1.GetNotificationRequest{Id: tt.id},
			)
			requireStatus(t, err, codes.InvalidArgument, reasonInvalidArgument)
		})
	}
}

func TestCancelNotificationRejectsInvalidID(t *testing.T) {
	handler := newNotificationHandler(nil)
	tests := []struct {
		name string
		id   string
	}{
		{name: "empty", id: ""},
		{name: "malformed", id: "not-a-uuid"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := handler.CancelNotification(
				context.Background(),
				&notifyv1.CancelNotificationRequest{Id: tt.id},
			)
			requireStatus(t, err, codes.InvalidArgument, reasonInvalidArgument)
		})
	}
}

func statusPointer(status notification.Status) *notification.Status {
	return &status
}
