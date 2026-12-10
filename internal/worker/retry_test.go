package worker

import (
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func TestRetryPlanAttempts(t *testing.T) {
	delays := []time.Duration{
		100 * time.Millisecond,
		200 * time.Millisecond,
		300 * time.Millisecond,
		400 * time.Millisecond,
	}
	plan, err := NewRetryPlan(delays)
	if err != nil {
		t.Fatalf("NewRetryPlan() error = %v", err)
	}

	if got := plan.MaxAttempts(); got != 5 {
		t.Fatalf("MaxAttempts() = %d, want 5", got)
	}

	tests := []struct {
		name    string
		attempt int
		want    RetryDecision
		wantErr bool
	}{
		{
			name:    "attempt 1",
			attempt: 1,
			want:    RetryDecision{Retry: true, Delay: 100 * time.Millisecond, NextAttempt: 2},
		},
		{
			name:    "attempt 2",
			attempt: 2,
			want:    RetryDecision{Retry: true, Delay: 200 * time.Millisecond, NextAttempt: 3},
		},
		{
			name:    "attempt 3",
			attempt: 3,
			want:    RetryDecision{Retry: true, Delay: 300 * time.Millisecond, NextAttempt: 4},
		},
		{
			name:    "attempt 4",
			attempt: 4,
			want:    RetryDecision{Retry: true, Delay: 400 * time.Millisecond, NextAttempt: 5},
		},
		{name: "attempt 5", attempt: 5, want: RetryDecision{Dead: true}},
		{name: "attempt 6", attempt: 6, want: RetryDecision{Dead: true}},
		{name: "attempt 0", attempt: 0, wantErr: true},
		{name: "attempt negative", attempt: -1, wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := plan.Plan(tc.attempt)
			if tc.wantErr {
				if err == nil {
					t.Fatal("Plan() error = nil, want error")
				}
				if got != (RetryDecision{}) {
					t.Fatalf("Plan() decision = %+v, want zero value", got)
				}
				return
			}

			if err != nil {
				t.Fatalf("Plan() error = %v", err)
			}
			if got != tc.want {
				t.Fatalf("Plan() = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestRetryPlanBoundaries(t *testing.T) {
	for count := 1; count <= 5; count++ {
		count := count
		t.Run(fmt.Sprintf("%d delays", count), func(t *testing.T) {
			delays := make([]time.Duration, count)
			for index := range delays {
				delays[index] = time.Duration(index+1) * time.Second
			}

			plan, err := NewRetryPlan(delays)
			if err != nil {
				t.Fatalf("NewRetryPlan() error = %v", err)
			}
			if got := plan.MaxAttempts(); got != count+1 {
				t.Fatalf("MaxAttempts() = %d, want %d", got, count+1)
			}

			for attempt := 1; attempt < count+1; attempt++ {
				decision, err := plan.Plan(attempt)
				if err != nil {
					t.Fatalf("Plan(%d) error = %v", attempt, err)
				}
				if !decision.Retry || decision.Dead {
					t.Fatalf("Plan(%d) = %+v, want retry", attempt, decision)
				}
				if decision.Delay != delays[attempt-1] {
					t.Fatalf("Plan(%d) delay = %s, want %s", attempt, decision.Delay, delays[attempt-1])
				}
				if decision.NextAttempt != attempt+1 {
					t.Fatalf("Plan(%d) next = %d, want %d", attempt, decision.NextAttempt, attempt+1)
				}
			}

			decision, err := plan.Plan(count + 1)
			if err != nil {
				t.Fatalf("Plan(%d) error = %v", count+1, err)
			}
			if !decision.Dead || decision.Retry {
				t.Fatalf("Plan(%d) = %+v, want dead", count+1, decision)
			}
		})
	}
}

func TestRetryPlanSingleDelay(t *testing.T) {
	plan, err := NewRetryPlan([]time.Duration{time.Millisecond})
	if err != nil {
		t.Fatalf("NewRetryPlan() error = %v", err)
	}
	if got := plan.MaxAttempts(); got != 2 {
		t.Fatalf("MaxAttempts() = %d, want 2", got)
	}

	decision, err := plan.Plan(1)
	if err != nil {
		t.Fatalf("Plan(1) error = %v", err)
	}
	want := RetryDecision{Retry: true, Delay: time.Millisecond, NextAttempt: 2}
	if decision != want {
		t.Fatalf("Plan(1) = %+v, want %+v", decision, want)
	}

	decision, err = plan.Plan(2)
	if err != nil {
		t.Fatalf("Plan(2) error = %v", err)
	}
	if want := (RetryDecision{Dead: true}); decision != want {
		t.Fatalf("Plan(2) = %+v, want %+v", decision, want)
	}
}

func TestNewRetryPlanValidation(t *testing.T) {
	tests := []struct {
		name   string
		delays []time.Duration
	}{
		{name: "nil", delays: nil},
		{name: "empty", delays: []time.Duration{}},
		{name: "zero delay", delays: []time.Duration{0}},
		{name: "below one millisecond", delays: []time.Duration{time.Millisecond - time.Nanosecond}},
		{name: "negative delay", delays: []time.Duration{-time.Second}},
		{
			name:   "equal delays",
			delays: []time.Duration{100 * time.Millisecond, 100 * time.Millisecond},
		},
		{
			name:   "decreasing delays",
			delays: []time.Duration{200 * time.Millisecond, 100 * time.Millisecond},
		},
		{
			name:   "late small delay",
			delays: []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, time.Millisecond},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := NewRetryPlan(tc.delays)
			if err == nil {
				t.Fatal("NewRetryPlan() error = nil, want error")
			}
			if plan != nil {
				t.Fatalf("NewRetryPlan() plan = %+v, want nil", plan)
			}
		})
	}
}

func TestRetryPlanDelaysClone(t *testing.T) {
	source := []time.Duration{
		100 * time.Millisecond,
		200 * time.Millisecond,
		300 * time.Millisecond,
		400 * time.Millisecond,
	}
	plan, err := NewRetryPlan(source)
	if err != nil {
		t.Fatalf("NewRetryPlan() error = %v", err)
	}

	source[0] = time.Second
	if got := plan.Delays()[0]; got != 100*time.Millisecond {
		t.Fatalf("Delays()[0] = %s, want 100ms", got)
	}

	first := plan.Delays()
	first[0] = time.Second
	if got := plan.Delays()[0]; got != 100*time.Millisecond {
		t.Fatalf("Delays()[0] after mutation = %s, want 100ms", got)
	}

	second := plan.Delays()
	second[1] = time.Second
	if got := plan.Delays()[1]; got != 200*time.Millisecond {
		t.Fatalf("Delays()[1] after mutation = %s, want 200ms", got)
	}
}

func TestRetryPlanNilReceiver(t *testing.T) {
	var plan *RetryPlan

	if _, err := plan.Plan(1); err == nil {
		t.Fatal("Plan() error = nil, want error")
	}
	if got := plan.MaxAttempts(); got != 0 {
		t.Fatalf("MaxAttempts() = %d, want 0", got)
	}
	if got := plan.Delays(); got != nil {
		t.Fatalf("Delays() = %v, want nil", got)
	}
}

func TestTruncateHeaderError(t *testing.T) {
	tests := []struct {
		name string
		text string
		want string
	}{
		{name: "short", text: "short error", want: "short error"},
		{name: "exactly limit", text: strings.Repeat("a", 512), want: strings.Repeat("a", 512)},
		{name: "empty", text: "", want: ""},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := truncateHeaderError(tc.text); got != tc.want {
				t.Fatalf("truncateHeaderError() = %q, want %q", got, tc.want)
			}
		})
	}

	long := []struct {
		name string
		text string
	}{
		{name: "long ascii", text: strings.Repeat("a", 2000)},
		{name: "long two byte runes", text: strings.Repeat("я", 300)},
		{name: "long three byte runes", text: strings.Repeat("界", 300)},
		{name: "long four byte runes", text: strings.Repeat("😀", 200)},
		{name: "invalid utf8", text: string([]byte{0xff, 0xfe, 'a', 'b'})},
	}

	for _, tc := range long {
		t.Run(tc.name, func(t *testing.T) {
			got := truncateHeaderError(tc.text)
			if len(got) > maxHeaderErrorBytes {
				t.Fatalf("len(result) = %d, want <= %d", len(got), maxHeaderErrorBytes)
			}
			if !utf8.ValidString(got) {
				t.Fatalf("result is not valid UTF-8: %q", got)
			}
			if repaired := strings.ToValidUTF8(got, ""); repaired != got {
				t.Fatalf("result contains broken rune: %q", got)
			}
		})
	}
}
