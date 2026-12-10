package email

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/google/uuid"
)

func TestNewMessageID(t *testing.T) {
	id := uuid.MustParse("11111111-1111-1111-1111-111111111111")
	want := "<11111111-1111-1111-1111-111111111111@notifyhub.local>"

	first := NewMessageID(id)
	if first != want {
		t.Fatalf("NewMessageID() = %q, want %q", first, want)
	}
	if second := NewMessageID(id); second != first {
		t.Fatalf("NewMessageID() is not stable: %q != %q", second, first)
	}

	other := NewMessageID(uuid.MustParse("22222222-2222-2222-2222-222222222222"))
	if other == first {
		t.Fatal("NewMessageID() returned the same value for different IDs")
	}
}

func TestNotificationIDFromMessageID(t *testing.T) {
	id := uuid.MustParse("11111111-1111-1111-1111-111111111111")
	messageID := NewMessageID(id)

	tests := []struct {
		name      string
		messageID string
		want      uuid.UUID
		wantOK    bool
	}{
		{name: "generated", messageID: messageID, want: id, wantOK: true},
		{name: "without brackets", messageID: id.String() + "@notifyhub.local", want: id, wantOK: true},
		{name: "with spaces", messageID: "  " + messageID + "  ", want: id, wantOK: true},
		{name: "upper domain", messageID: "<" + id.String() + "@NOTIFYHUB.LOCAL>", want: id, wantOK: true},
		{name: "wrong domain", messageID: "<" + id.String() + "@example.com>"},
		{name: "invalid uuid", messageID: "<not-a-uuid@notifyhub.local>"},
		{name: "missing domain", messageID: "<" + id.String() + ">"},
		{name: "empty", messageID: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := NotificationIDFromMessageID(tt.messageID)
			if ok != tt.wantOK {
				t.Fatalf("NotificationIDFromMessageID() ok = %v, want %v", ok, tt.wantOK)
			}
			if got != tt.want {
				t.Fatalf("NotificationIDFromMessageID() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestSanitizeSubject(t *testing.T) {
	tests := []struct {
		name    string
		subject string
		want    string
	}{
		{
			name:    "removes crlf injection",
			subject: "Hello\r\nBcc: attacker@example.com",
			want:    "HelloBcc: attacker@example.com",
		},
		{
			name:    "removes lone controls",
			subject: "a\rb\nc",
			want:    "abc",
		},
		{
			name:    "trims spaces",
			subject: "  hello  ",
			want:    "hello",
		},
		{
			name:    "keeps unicode",
			subject: "Привет, мир",
			want:    "Привет, мир",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := SanitizeSubject(tt.subject); got != tt.want {
				t.Fatalf("SanitizeSubject() = %q, want %q", got, tt.want)
			}
		})
	}

	t.Run("truncates by runes", func(t *testing.T) {
		subject := strings.Repeat("Ж", MaxSubjectRunes+50)
		got := SanitizeSubject(subject)
		if count := utf8.RuneCountInString(got); count != MaxSubjectRunes {
			t.Fatalf("SanitizeSubject() length = %d, want %d", count, MaxSubjectRunes)
		}
		if !utf8.ValidString(got) {
			t.Fatal("SanitizeSubject() returned invalid UTF-8")
		}
	})

	t.Run("keeps exactly max runes", func(t *testing.T) {
		subject := strings.Repeat("x", MaxSubjectRunes)
		if got := SanitizeSubject(subject); got != subject {
			t.Fatalf("SanitizeSubject() changed subject at max length")
		}
	})
}
