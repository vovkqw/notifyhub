package notification

import (
	"fmt"
	"testing"
)

func TestStatusValues(t *testing.T) {
	valid := []Status{
		StatusPending,
		StatusScheduled,
		StatusRetrying,
		StatusDelivered,
		StatusFailed,
		StatusDead,
		StatusCanceled,
	}
	for _, status := range valid {
		if !status.Valid() {
			t.Errorf("Status(%q).Valid() = false, want true", status)
		}
	}

	for _, status := range []Status{"", "unknown", "PENDING"} {
		if status.Valid() {
			t.Errorf("Status(%q).Valid() = true, want false", status)
		}
	}
}

func TestStatusTerminal(t *testing.T) {
	tests := []struct {
		status Status
		want   bool
	}{
		{status: StatusPending},
		{status: StatusScheduled},
		{status: StatusRetrying},
		{status: StatusDelivered, want: true},
		{status: StatusFailed, want: true},
		{status: StatusDead, want: true},
		{status: StatusCanceled, want: true},
		{status: Status("unknown")},
	}

	for _, tc := range tests {
		t.Run(string(tc.status), func(t *testing.T) {
			if got := tc.status.Terminal(); got != tc.want {
				t.Fatalf("Terminal() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestStatusCanTransitionTo(t *testing.T) {
	statuses := []Status{
		StatusPending,
		StatusScheduled,
		StatusRetrying,
		StatusDelivered,
		StatusFailed,
		StatusDead,
		StatusCanceled,
	}

	allowed := map[Status]map[Status]bool{
		StatusPending: {
			StatusRetrying:  true,
			StatusDelivered: true,
			StatusFailed:    true,
			StatusDead:      true,
			StatusCanceled:  true,
		},
		StatusScheduled: {
			StatusPending:   true,
			StatusRetrying:  true,
			StatusDelivered: true,
			StatusFailed:    true,
			StatusDead:      true,
			StatusCanceled:  true,
		},
		StatusRetrying: {
			StatusRetrying:  true,
			StatusDelivered: true,
			StatusFailed:    true,
			StatusDead:      true,
			StatusCanceled:  true,
		},
		StatusFailed: {StatusPending: true},
		StatusDead:   {StatusPending: true},
	}

	for _, from := range statuses {
		for _, to := range statuses {
			from, to := from, to
			t.Run(fmt.Sprintf("%s_to_%s", from, to), func(t *testing.T) {
				want := allowed[from][to]
				if got := from.CanTransitionTo(to); got != want {
					t.Fatalf("%s.CanTransitionTo(%s) = %v, want %v", from, to, got, want)
				}
			})
		}
	}

	if StatusPending.CanTransitionTo(Status("unknown")) {
		t.Fatal("pending -> unknown is allowed")
	}
	if Status("unknown").CanTransitionTo(StatusPending) {
		t.Fatal("unknown -> pending is allowed")
	}
}

func TestOutcomeValues(t *testing.T) {
	valid := []Outcome{
		OutcomeSuccess,
		OutcomeTransientError,
		OutcomePermanentError,
		OutcomeCanceled,
	}
	for _, outcome := range valid {
		if !outcome.Valid() {
			t.Errorf("Outcome(%q).Valid() = false, want true", outcome)
		}
	}

	for _, outcome := range []Outcome{"", "unknown", "SUCCESS"} {
		if outcome.Valid() {
			t.Errorf("Outcome(%q).Valid() = true, want false", outcome)
		}
	}
}
