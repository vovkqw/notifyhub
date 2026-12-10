package notification

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/vovkqw/notifyhub/internal/observability"
	"github.com/vovkqw/notifyhub/internal/store"
)

func TestNewServiceOptions(t *testing.T) {
	service := NewService(nil)
	if service.now == nil {
		t.Fatal("default clock is nil")
	}
	if service.idempotencyTTL != defaultIdempotencyTTL {
		t.Fatalf("default idempotency TTL = %s, want %s", service.idempotencyTTL, defaultIdempotencyTTL)
	}
	if service.metrics != nil {
		t.Fatal("default metrics are not nil")
	}

	metrics := observability.NewMetrics()
	service = NewService(nil, WithIdempotencyTTL(time.Hour), WithMetrics(metrics), nil)
	if service.idempotencyTTL != time.Hour {
		t.Fatalf("idempotency TTL = %s, want 1h", service.idempotencyTTL)
	}
	if service.metrics != metrics {
		t.Fatal("metrics option was not applied")
	}

	service = NewService(nil, WithIdempotencyTTL(0), WithIdempotencyTTL(-time.Second))
	if service.idempotencyTTL != defaultIdempotencyTTL {
		t.Fatalf("non-positive TTL changed value to %s", service.idempotencyTTL)
	}
}

func TestPostgresConversions(t *testing.T) {
	id := uuid.MustParse("4bf92f35-77b3-4da6-a3ce-929d0e0e4736")
	if got := uuidFromPg(toPgUUID(id)); got != id {
		t.Fatalf("uuid roundtrip = %s, want %s", got, id)
	}
	if got := uuidFromPg(pgtype.UUID{}); got != uuid.Nil {
		t.Fatalf("invalid uuid = %s, want nil", got)
	}
	if got := uuidFromPg(pgtype.UUID{Bytes: id, Valid: true}); got != id {
		t.Fatalf("valid uuid = %s, want %s", got, id)
	}
	if got := uuidPtrFromPg(pgtype.UUID{}); got != nil {
		t.Fatalf("invalid uuid pointer = %v, want nil", got)
	}
	if got := toPgUUIDPtr(nil); got.Valid {
		t.Fatal("nil uuid pointer is valid")
	}
	if got := uuidPtrFromPg(toPgUUID(id)); got == nil || *got != id {
		t.Fatalf("uuid pointer roundtrip = %v, want %s", got, id)
	}
	if got := uuidPtrFromPg(pgtype.UUID{Bytes: id, Valid: true}); got == nil || *got != id {
		t.Fatalf("uuid ptr from pg = %v, want %s", got, id)
	}
}

func TestTextConversions(t *testing.T) {
	if got := toPgText(nil); got.Valid {
		t.Fatal("nil text is valid")
	}
	value := "hello"
	if got := toPgText(&value); !got.Valid || got.String != value {
		t.Fatalf("toPgText() = %+v, want %q", got, value)
	}
	if got := optionalPgText(""); got.Valid {
		t.Fatal("empty optional text is valid")
	}
	if got := optionalPgText(value); !got.Valid || got.String != value {
		t.Fatalf("optionalPgText() = %+v, want %q", got, value)
	}
	if got := textFromPg(pgtype.Text{}); got != nil {
		t.Fatalf("invalid text = %v, want nil", got)
	}
	if got := textFromPg(pgtype.Text{String: value, Valid: true}); got == nil || *got != value {
		t.Fatalf("valid text = %v, want %q", got, value)
	}
}

func TestTimeAndIntConversions(t *testing.T) {
	instant := time.Date(2026, 12, 9, 12, 30, 45, 123456789, time.UTC)
	if got := timestamptzFromPg(toPgTimestamptz(instant)); !got.Equal(instant) {
		t.Fatalf("timestamptz roundtrip = %s, want %s", got, instant)
	}
	if got := timestamptzFromPg(pgtype.Timestamptz{}); !got.IsZero() {
		t.Fatalf("invalid timestamptz = %s, want zero", got)
	}
	if got := timestamptzPtrFromPg(pgtype.Timestamptz{}); got != nil {
		t.Fatalf("invalid timestamptz pointer = %v, want nil", got)
	}
	if got := timestamptzPtrFromPg(toPgTimestamptz(instant)); got == nil || !got.Equal(instant) {
		t.Fatalf("timestamptz pointer = %v, want %s", got, instant)
	}

	number := int32(42)
	if got := int4FromPg(pgtype.Int4{Int32: number, Valid: true}); got == nil || *got != number {
		t.Fatalf("valid int4 = %v, want %d", got, number)
	}
	if got := int4FromPg(pgtype.Int4{}); got != nil {
		t.Fatalf("invalid int4 = %v, want nil", got)
	}
}

func TestNotificationFromStore(t *testing.T) {
	id := uuid.MustParse("4bf92f35-77b3-4da6-a3ce-929d0e0e4736")
	endpoint := uuid.MustParse("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
	email := "user@example.test"
	template := "welcome"
	lastError := "failed"
	instant := time.Date(2026, 12, 9, 12, 30, 45, 123456789, time.UTC)

	row := store.Notification{
		ID:                toPgUUID(id),
		Channel:           string(ChannelEmail),
		Email:             toPgText(&email),
		WebhookEndpointID: toPgUUIDPtr(&endpoint),
		TemplateSlug:      toPgText(&template),
		Payload:           []byte(`{"name":"Ada"}`),
		Status:            string(StatusRetrying),
		ScheduledAt:       toPgTimestamptz(instant),
		Attempts:          3,
		LastError:         toPgText(&lastError),
		DeliveredAt:       toPgTimestamptz(instant.Add(time.Minute)),
		CanceledAt:        toPgTimestamptz(instant.Add(2 * time.Minute)),
		CreatedAt:         toPgTimestamptz(instant),
		UpdatedAt:         toPgTimestamptz(instant.Add(3 * time.Minute)),
	}

	got := notificationFromStore(row)
	want := Notification{
		ID:                id,
		Channel:           ChannelEmail,
		Email:             &email,
		WebhookEndpointID: &endpoint,
		TemplateSlug:      &template,
		Payload:           []byte(`{"name":"Ada"}`),
		Status:            StatusRetrying,
		ScheduledAt:       instant,
		Attempts:          3,
		LastError:         &lastError,
		DeliveredAt:       timePtr(instant.Add(time.Minute)),
		CanceledAt:        timePtr(instant.Add(2 * time.Minute)),
		CreatedAt:         instant,
		UpdatedAt:         instant.Add(3 * time.Minute),
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("notificationFromStore() = %#v, want %#v", got, want)
	}
}

func TestAttemptFromStore(t *testing.T) {
	id := uuid.MustParse("4bf92f35-77b3-4da6-a3ce-929d0e0e4736")
	instant := time.Date(2026, 12, 9, 12, 30, 45, 123456789, time.UTC)
	providerStatus := int32(202)
	errorText := "provider error"
	duration := int32(150)

	row := store.NotificationAttempt{
		ID:             7,
		NotificationID: toPgUUID(id),
		AttemptNo:      2,
		Outcome:        string(OutcomeTransientError),
		ProviderStatus: pgtype.Int4{Int32: providerStatus, Valid: true},
		Error:          toPgText(&errorText),
		DurationMs:     pgtype.Int4{Int32: duration, Valid: true},
		StartedAt:      toPgTimestamptz(instant),
		FinishedAt:     toPgTimestamptz(instant.Add(time.Second)),
	}

	got := attemptFromStore(row)
	if got.ID != 7 || got.NotificationID != id || got.AttemptNo != 2 {
		t.Fatalf("attempt identity = %#v", got)
	}
	if got.Outcome != OutcomeTransientError {
		t.Fatalf("outcome = %q, want %q", got.Outcome, OutcomeTransientError)
	}
	if got.ProviderStatus == nil || *got.ProviderStatus != providerStatus {
		t.Fatalf("provider status = %v, want %d", got.ProviderStatus, providerStatus)
	}
	if got.Error == nil || *got.Error != errorText {
		t.Fatalf("error = %v, want %q", got.Error, errorText)
	}
	if got.DurationMS == nil || *got.DurationMS != duration {
		t.Fatalf("duration = %v, want %d", got.DurationMS, duration)
	}
	if !got.StartedAt.Equal(instant) || got.FinishedAt == nil || !got.FinishedAt.Equal(instant.Add(time.Second)) {
		t.Fatalf("timestamps = %s / %v", got.StartedAt, got.FinishedAt)
	}
}

func TestIsUniqueViolation(t *testing.T) {
	unique := &pgconn.PgError{Code: uniqueViolationCode}
	if !isUniqueViolation(unique) {
		t.Fatal("unique violation was not detected")
	}
	if !isUniqueViolation(errors.Join(errors.New("wrap"), unique)) {
		t.Fatal("wrapped unique violation was not detected")
	}
	if isUniqueViolation(&pgconn.PgError{Code: "23503"}) {
		t.Fatal("foreign key violation detected as unique")
	}
	if isUniqueViolation(errors.New("plain error")) {
		t.Fatal("plain error detected as unique violation")
	}
}

func TestCanonicalHashUnicodeAndNestedData(t *testing.T) {
	scheduled := time.Date(2026, 12, 9, 12, 30, 45, 0, time.UTC)
	data := map[string]any{
		"имя":   "Анна",
		"emoji": "🎉",
		"meta": map[string]any{
			"city": "東京",
			"note": "line 1\r\nline 2",
		},
	}

	first, err := canonicalHash(ChannelEmail, "user@example.test", "welcome", data, &scheduled)
	if err != nil {
		t.Fatalf("canonicalHash() error = %v", err)
	}

	reordered := map[string]any{
		"meta": map[string]any{
			"note": "line 1\r\nline 2",
			"city": "東京",
		},
		"emoji": "🎉",
		"имя":   "Анна",
	}
	second, err := canonicalHash(ChannelEmail, "user@example.test", "welcome", reordered, &scheduled)
	if err != nil {
		t.Fatalf("canonicalHash() error = %v", err)
	}
	if !reflect.DeepEqual(first, second) {
		t.Fatal("hashes differ for reordered nested data")
	}
}

func TestCanonicalHashRejectsUnserializableData(t *testing.T) {
	if _, err := canonicalHash(ChannelEmail, "user@example.test", "welcome", map[string]any{
		"bad": make(chan int),
	}, nil); err == nil {
		t.Fatal("canonicalHash() accepted unserializable data")
	}
}

func TestCursorStabilityForSameTimestamp(t *testing.T) {
	createdAt := time.Date(2026, 12, 9, 12, 30, 45, 123456789, time.UTC)
	first := Notification{ID: uuid.MustParse("4bf92f35-77b3-4da6-a3ce-929d0e0e4736"), CreatedAt: createdAt}
	second := Notification{ID: uuid.MustParse("6ba7b810-9dad-11d1-80b4-00c04fd430c8"), CreatedAt: createdAt}

	firstToken := encodeCursor(first)
	secondToken := encodeCursor(second)
	if firstToken == secondToken {
		t.Fatal("cursors for different IDs match")
	}

	for _, tc := range []struct {
		token string
		id    uuid.UUID
	}{
		{token: firstToken, id: first.ID},
		{token: secondToken, id: second.ID},
	} {
		gotAt, gotID, err := decodeCursor(tc.token)
		if err != nil {
			t.Fatalf("decodeCursor() error = %v", err)
		}
		if !gotAt.Equal(createdAt) || gotID != tc.id {
			t.Fatalf("cursor roundtrip = %s/%s, want %s/%s", gotAt, gotID, createdAt, tc.id)
		}
	}
}

func timePtr(value time.Time) *time.Time {
	return &value
}
