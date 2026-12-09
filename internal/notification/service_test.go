package notification

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestCanonicalHashDeterministic(t *testing.T) {
	scheduled := time.Date(2026, 12, 9, 12, 30, 45, 123456789, time.UTC)

	first, err := canonicalHash(ChannelEmail, "user@example.test", "welcome", map[string]any{
		"name": "Ada",
		"meta": map[string]any{"b": 2, "a": 1},
	}, &scheduled)
	if err != nil {
		t.Fatalf("canonicalHash() error = %v", err)
	}
	second, err := canonicalHash(ChannelEmail, "user@example.test", "welcome", map[string]any{
		"meta": map[string]any{"a": 1, "b": 2},
		"name": "Ada",
	}, &scheduled)
	if err != nil {
		t.Fatalf("canonicalHash() error = %v", err)
	}

	if !bytes.Equal(first, second) {
		t.Fatal("hashes differ when map insertion order differs")
	}
	if len(first) != sha256.Size {
		t.Fatalf("hash length = %d, want %d", len(first), sha256.Size)
	}
}

func TestCanonicalHashIncludesRequestFields(t *testing.T) {
	scheduled := time.Date(2026, 12, 9, 12, 30, 45, 0, time.UTC)
	data := map[string]any{"name": "Ada"}

	base, err := canonicalHash(ChannelEmail, "user@example.test", "welcome", data, &scheduled)
	if err != nil {
		t.Fatalf("canonicalHash() error = %v", err)
	}

	cases := []struct {
		name      string
		channel   Channel
		target    string
		template  string
		data      map[string]any
		scheduled *time.Time
	}{
		{"different target", ChannelEmail, "other@example.test", "welcome", data, &scheduled},
		{"different template", ChannelEmail, "user@example.test", "password-reset", data, &scheduled},
		{"different channel", ChannelWebhook, "user@example.test", "welcome", data, &scheduled},
		{"different data", ChannelEmail, "user@example.test", "welcome", map[string]any{"name": "Grace"}, &scheduled},
		{"different timestamp", ChannelEmail, "user@example.test", "welcome", data, ptrTime(scheduled.Add(time.Microsecond))},
		{"omitted timestamp", ChannelEmail, "user@example.test", "welcome", data, nil},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := canonicalHash(tc.channel, tc.target, tc.template, tc.data, tc.scheduled)
			if err != nil {
				t.Fatalf("canonicalHash() error = %v", err)
			}
			if bytes.Equal(got, base) {
				t.Fatal("hash did not change")
			}
		})
	}
}

func TestCanonicalHashTimestampPrecision(t *testing.T) {
	baseTime := time.Date(2026, 12, 9, 12, 30, 45, 123456789, time.UTC)
	base := mustCanonicalHash(t, baseTime)
	sameMicro := mustCanonicalHash(t, baseTime.Truncate(time.Microsecond))

	if !bytes.Equal(base, sameMicro) {
		t.Fatal("hashes differ within the same microsecond")
	}

	nextMicro := mustCanonicalHash(t, baseTime.Truncate(time.Microsecond).Add(time.Microsecond))
	if bytes.Equal(base, nextMicro) {
		t.Fatal("hashes match across different microseconds")
	}
}

func TestCanonicalHashTimestampNormalizesToUTC(t *testing.T) {
	instant := time.Date(2026, 12, 9, 12, 30, 45, 123456000, time.UTC)
	zone := time.FixedZone("UTC+3", 3*60*60)

	utcHash := mustCanonicalHash(t, instant)
	zonedHash := mustCanonicalHash(t, instant.In(zone))

	if !bytes.Equal(utcHash, zonedHash) {
		t.Fatal("hashes differ for the same instant in different zones")
	}
}

func TestCanonicalHashOmittedTimestamp(t *testing.T) {
	scheduled := time.Date(2026, 12, 9, 12, 30, 45, 0, time.UTC)

	omitted, err := canonicalHash(ChannelEmail, "user@example.test", "welcome", nil, nil)
	if err != nil {
		t.Fatalf("canonicalHash() error = %v", err)
	}
	explicit, err := canonicalHash(ChannelEmail, "user@example.test", "welcome", nil, &scheduled)
	if err != nil {
		t.Fatalf("canonicalHash() error = %v", err)
	}

	if bytes.Equal(omitted, explicit) {
		t.Fatal("omitted and explicit scheduled_at hashes match")
	}
}

func TestBuildCreatePlanEmail(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	email := "user@example.test"

	plan, err := buildCreatePlan(CreateInput{
		IdempotencyKey: "key-12345",
		Email:          &email,
		TemplateSlug:   "welcome",
		Data:           map[string]any{"name": "Ada"},
	}, now)
	if err != nil {
		t.Fatalf("buildCreatePlan() error = %v", err)
	}

	if plan.channel != ChannelEmail {
		t.Errorf("channel = %q, want %q", plan.channel, ChannelEmail)
	}
	if plan.email == nil || *plan.email != email {
		t.Errorf("email = %v, want %q", plan.email, email)
	}
	if plan.templateSlug == nil || *plan.templateSlug != "welcome" {
		t.Errorf("template = %v, want welcome", plan.templateSlug)
	}
	if plan.webhookEndpointID != nil {
		t.Errorf("webhook endpoint = %v, want nil", plan.webhookEndpointID)
	}
	if plan.status != StatusPending {
		t.Errorf("status = %q, want %q", plan.status, StatusPending)
	}
	if !plan.scheduledAt.Equal(now) {
		t.Errorf("scheduledAt = %s, want %s", plan.scheduledAt, now)
	}
	if string(plan.payload) != `{"name":"Ada"}` {
		t.Errorf("payload = %s", plan.payload)
	}
	if len(plan.requestHash) != sha256.Size {
		t.Errorf("request hash length = %d, want %d", len(plan.requestHash), sha256.Size)
	}
}

func TestBuildCreatePlanNilDataBecomesEmptyObject(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	email := "user@example.test"

	plan, err := buildCreatePlan(CreateInput{
		IdempotencyKey: "key-12345",
		Email:          &email,
		TemplateSlug:   "welcome",
	}, now)
	if err != nil {
		t.Fatalf("buildCreatePlan() error = %v", err)
	}

	if string(plan.payload) != `{}` {
		t.Errorf("payload = %s, want {}", plan.payload)
	}
}

func TestBuildCreatePlanScheduling(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	email := "user@example.test"

	tests := []struct {
		name      string
		scheduled time.Time
		want      Status
	}{
		{"default is pending", now, StatusPending},
		{"exactly one second is pending", now.Add(time.Second), StatusPending},
		{"two seconds is scheduled", now.Add(2 * time.Second), StatusScheduled},
		{"thirty days is allowed", now.Add(30 * 24 * time.Hour), StatusScheduled},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			scheduled := tc.scheduled
			plan, err := buildCreatePlan(CreateInput{
				IdempotencyKey: "key-12345",
				Email:          &email,
				TemplateSlug:   "welcome",
				ScheduledAt:    &scheduled,
			}, now)
			if err != nil {
				t.Fatalf("buildCreatePlan() error = %v", err)
			}
			if plan.status != tc.want {
				t.Errorf("status = %q, want %q", plan.status, tc.want)
			}
			if !plan.scheduledAt.Equal(tc.scheduled) {
				t.Errorf("scheduledAt = %s, want %s", plan.scheduledAt, tc.scheduled)
			}
		})
	}
}

func TestBuildCreatePlanScheduledAtIsUTC(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	email := "user@example.test"
	scheduled := time.Date(2026, 12, 9, 18, 0, 0, 0, time.FixedZone("UTC+3", 3*60*60))

	plan, err := buildCreatePlan(CreateInput{
		IdempotencyKey: "key-12345",
		Email:          &email,
		TemplateSlug:   "welcome",
		ScheduledAt:    &scheduled,
	}, now)
	if err != nil {
		t.Fatalf("buildCreatePlan() error = %v", err)
	}

	if plan.scheduledAt.Location() != time.UTC {
		t.Errorf("location = %v, want UTC", plan.scheduledAt.Location())
	}
	if !plan.scheduledAt.Equal(scheduled) {
		t.Errorf("scheduledAt = %s, want %s", plan.scheduledAt, scheduled)
	}
}

func TestBuildCreatePlanWebhook(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	endpointID := uuid.New()

	plan, err := buildCreatePlan(CreateInput{
		IdempotencyKey:    "key-12345",
		WebhookEndpointID: &endpointID,
	}, now)
	if err != nil {
		t.Fatalf("buildCreatePlan() error = %v", err)
	}

	if plan.channel != ChannelWebhook {
		t.Errorf("channel = %q, want %q", plan.channel, ChannelWebhook)
	}
	if plan.webhookEndpointID == nil || *plan.webhookEndpointID != endpointID {
		t.Errorf("endpoint = %v, want %s", plan.webhookEndpointID, endpointID)
	}
	if plan.email != nil {
		t.Errorf("email = %v, want nil", plan.email)
	}
	if plan.templateSlug != nil {
		t.Errorf("template = %v, want nil", plan.templateSlug)
	}
}

func TestBuildCreatePlanRejectsInvalidInput(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	email := "user@example.test"
	endpointID := uuid.New()
	tooFar := now.Add(30*24*time.Hour + time.Second)

	tests := []struct {
		name  string
		input CreateInput
	}{
		{
			name:  "idempotency key too short",
			input: CreateInput{IdempotencyKey: strings.Repeat("k", 7), Email: &email, TemplateSlug: "welcome"},
		},
		{
			name:  "idempotency key too long",
			input: CreateInput{IdempotencyKey: strings.Repeat("k", 129), Email: &email, TemplateSlug: "welcome"},
		},
		{
			name:  "no target",
			input: CreateInput{IdempotencyKey: "key-12345"},
		},
		{
			name: "both targets",
			input: CreateInput{
				IdempotencyKey:    "key-12345",
				Email:             &email,
				WebhookEndpointID: &endpointID,
				TemplateSlug:      "welcome",
			},
		},
		{
			name:  "empty email",
			input: CreateInput{IdempotencyKey: "key-12345", Email: ptrString("   "), TemplateSlug: "welcome"},
		},
		{
			name:  "email without template",
			input: CreateInput{IdempotencyKey: "key-12345", Email: &email},
		},
		{
			name:  "webhook with template",
			input: CreateInput{IdempotencyKey: "key-12345", WebhookEndpointID: &endpointID, TemplateSlug: "welcome"},
		},
		{
			name: "payload too large",
			input: CreateInput{
				IdempotencyKey: "key-12345",
				Email:          &email,
				TemplateSlug:   "welcome",
				Data:           map[string]any{"blob": strings.Repeat("a", maxPayloadBytes)},
			},
		},
		{
			name: "data not serializable",
			input: CreateInput{
				IdempotencyKey: "key-12345",
				Email:          &email,
				TemplateSlug:   "welcome",
				Data:           map[string]any{"bad": make(chan int)},
			},
		},
		{
			name: "scheduled too far ahead",
			input: CreateInput{
				IdempotencyKey: "key-12345",
				Email:          &email,
				TemplateSlug:   "welcome",
				ScheduledAt:    &tooFar,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := buildCreatePlan(tc.input, now); !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("error = %v, want ErrInvalidArgument", err)
			}
		})
	}
}

func TestBuildCreatePlanAcceptsIdempotencyKeyBoundaries(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	email := "user@example.test"

	for _, key := range []string{strings.Repeat("k", 8), strings.Repeat("k", 128)} {
		_, err := buildCreatePlan(CreateInput{
			IdempotencyKey: key,
			Email:          &email,
			TemplateSlug:   "welcome",
		}, now)
		if err != nil {
			t.Errorf("key length %d: error = %v", len(key), err)
		}
	}
}

func mustCanonicalHash(t *testing.T, scheduled time.Time) []byte {
	t.Helper()

	hash, err := canonicalHash(ChannelEmail, "user@example.test", "welcome", nil, &scheduled)
	if err != nil {
		t.Fatalf("canonicalHash() error = %v", err)
	}

	return hash
}

func ptrTime(value time.Time) *time.Time {
	return &value
}

func ptrString(value string) *string {
	return &value
}
