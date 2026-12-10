package template

import (
	"reflect"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestRenderSeedLikeTemplates(t *testing.T) {
	data := map[string]any{
		"name":    "Анна",
		"payload": map[string]any{"name": "Анна"},
	}

	got, err := Render(
		"Welcome, {{.name}}",
		"Hello {{.name}},\npayload name: {{.payload.name}}",
		data,
	)
	if err != nil {
		t.Fatalf("Render() error = %v", err)
	}

	want := Rendered{
		Subject: "Welcome, Анна",
		Body:    "Hello Анна,\npayload name: Анна",
	}
	if got != want {
		t.Errorf("Render() = %#v, want %#v", got, want)
	}
}

func TestRenderUnicodeAndNoHTMLEscaping(t *testing.T) {
	got, err := Render(
		"Привет, {{.name}} 👋",
		"你好, {{.name}}! <strong>{{.city}}</strong> & {{.emoji}}",
		map[string]any{
			"name":  "München",
			"city":  "東京",
			"emoji": "🎉",
		},
	)
	if err != nil {
		t.Fatalf("Render() error = %v", err)
	}

	want := Rendered{
		Subject: "Привет, München 👋",
		Body:    "你好, München! <strong>東京</strong> & 🎉",
	}
	if got != want {
		t.Errorf("Render() = %#v, want %#v", got, want)
	}
}

func TestRenderPreservesCRLF(t *testing.T) {
	got, err := Render(
		"Subject\r\nline",
		"line 1\r\nline 2\r\n{{.name}}\r\n",
		map[string]any{"name": "Анна"},
	)
	if err != nil {
		t.Fatalf("Render() error = %v", err)
	}

	want := Rendered{
		Subject: "Subject\r\nline",
		Body:    "line 1\r\nline 2\r\nАнна\r\n",
	}
	if got != want {
		t.Fatalf("Render() = %#v, want %#v", got, want)
	}
	if strings.Contains(strings.ReplaceAll(got.Body, "\r\n", ""), "\n") {
		t.Fatal("Render() normalized CRLF into LF")
	}
}

func TestRenderMissingKey(t *testing.T) {
	check := func(t *testing.T, subject, body string) {
		t.Helper()

		got, err := Render(subject, body, map[string]any{"name": "Анна"})
		if err == nil {
			t.Fatal("Render() error = nil, want error")
		}
		if got != (Rendered{}) {
			t.Errorf("Render() = %#v, want zero value", got)
		}
		if !strings.Contains(err.Error(), "missing") {
			t.Errorf("Render() error = %v, want mention of missing key", err)
		}
	}

	t.Run("subject", func(t *testing.T) {
		check(t, "Hello {{.missing}}", "valid body")
	})
	t.Run("body", func(t *testing.T) {
		check(t, "valid subject", "Hello {{.missing}}")
	})
}

func TestRenderInvalidSyntax(t *testing.T) {
	check := func(t *testing.T, subject, body, wantContext string) {
		t.Helper()

		got, err := Render(subject, body, map[string]any{"name": "Анна"})
		if err == nil {
			t.Fatal("Render() error = nil, want error")
		}
		if got != (Rendered{}) {
			t.Errorf("Render() = %#v, want zero value", got)
		}
		if !strings.Contains(err.Error(), wantContext) {
			t.Errorf("Render() error = %v, want context %q", err, wantContext)
		}
	}

	t.Run("subject", func(t *testing.T) {
		check(t, "Hello {{.name", "valid body", "parse subject")
	})
	t.Run("body", func(t *testing.T) {
		check(t, "valid subject", "Hello {{.name", "parse body")
	})
}

func TestRenderEmptyTemplates(t *testing.T) {
	got, err := Render("", "", map[string]any{})
	if err != nil {
		t.Fatalf("Render() error = %v", err)
	}
	if got != (Rendered{}) {
		t.Errorf("Render() = %#v, want empty result", got)
	}
}

func TestBuildData(t *testing.T) {
	notificationID := uuid.MustParse("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
	payload := map[string]any{
		"name":  "Анна",
		"link":  "https://example.com/reset",
		"count": 3,
	}

	data := BuildData(payload, notificationID, "user@example.com")

	if data["name"] != "Анна" {
		t.Errorf("data[name] = %v, want Анна", data["name"])
	}
	if data["link"] != "https://example.com/reset" {
		t.Errorf("data[link] = %v, want reset link", data["link"])
	}
	if data["count"] != 3 {
		t.Errorf("data[count] = %v, want 3", data["count"])
	}
	if data["notification_id"] != notificationID.String() {
		t.Errorf("data[notification_id] = %v, want %s", data["notification_id"], notificationID)
	}
	if data["email"] != "user@example.com" {
		t.Errorf("data[email] = %v, want user@example.com", data["email"])
	}

	wantPayload := map[string]any{
		"name":  "Анна",
		"link":  "https://example.com/reset",
		"count": 3,
	}
	if !reflect.DeepEqual(data["payload"], wantPayload) {
		t.Errorf("data[payload] = %#v, want %#v", data["payload"], wantPayload)
	}

	payload["name"] = "Иван"
	if data["name"] != "Анна" {
		t.Errorf("data[name] = %v after payload mutation, want Анна", data["name"])
	}
	nested, ok := data["payload"].(map[string]any)
	if !ok {
		t.Fatalf("data[payload] type = %T, want map[string]any", data["payload"])
	}
	if nested["name"] != "Анна" {
		t.Errorf("data[payload][name] = %v after payload mutation, want Анна", nested["name"])
	}
}

func TestBuildDataReservedKeysOverridePayload(t *testing.T) {
	notificationID := uuid.MustParse("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
	payload := map[string]any{
		"payload":         "old payload",
		"notification_id": "old id",
		"email":           "old@example.com",
		"name":            "Анна",
	}

	data := BuildData(payload, notificationID, "new@example.com")

	if data["notification_id"] != notificationID.String() {
		t.Errorf("data[notification_id] = %v, want %s", data["notification_id"], notificationID)
	}
	if data["email"] != "new@example.com" {
		t.Errorf("data[email] = %v, want new@example.com", data["email"])
	}

	wantPayload := map[string]any{
		"payload":         "old payload",
		"notification_id": "old id",
		"email":           "old@example.com",
		"name":            "Анна",
	}
	if !reflect.DeepEqual(data["payload"], wantPayload) {
		t.Errorf("data[payload] = %#v, want %#v", data["payload"], wantPayload)
	}
}

func TestBuildDataNilPayload(t *testing.T) {
	notificationID := uuid.MustParse("6ba7b810-9dad-11d1-80b4-00c04fd430c8")

	data := BuildData(nil, notificationID, "user@example.com")

	if len(data) != 3 {
		t.Errorf("len(data) = %d, want 3", len(data))
	}
	if data["notification_id"] != notificationID.String() {
		t.Errorf("data[notification_id] = %v, want %s", data["notification_id"], notificationID)
	}
	if data["email"] != "user@example.com" {
		t.Errorf("data[email] = %v, want user@example.com", data["email"])
	}

	nested, ok := data["payload"].(map[string]any)
	if !ok {
		t.Fatalf("data[payload] type = %T, want map[string]any", data["payload"])
	}
	if nested == nil {
		t.Fatal("data[payload] = nil, want empty map")
	}
	if len(nested) != 0 {
		t.Errorf("len(data[payload]) = %d, want 0", len(nested))
	}
}
