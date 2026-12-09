package observability

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
)

func records(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()

	if buf.Len() == 0 {
		return nil
	}

	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("decode log line %q: %v", line, err)
		}
		out = append(out, rec)
	}
	return out
}

func singleRecord(t *testing.T, buf *bytes.Buffer) map[string]any {
	t.Helper()

	recs := records(t, buf)
	if len(recs) != 1 {
		t.Fatalf("got %d log records, want 1; output: %q", len(recs), buf.String())
	}
	return recs[0]
}

func TestJSONFields(t *testing.T) {
	var buf bytes.Buffer
	logger := NewWithWriter(&buf, "info", "notifyhub", "v1.2.3", false)

	logger.Info("started")

	rec := singleRecord(t, &buf)
	if got := rec["msg"]; got != "started" {
		t.Errorf("msg = %v, want %q", got, "started")
	}
	if got := rec["level"]; got != "INFO" {
		t.Errorf("level = %v, want %q", got, "INFO")
	}
	if got := rec["service"]; got != "notifyhub" {
		t.Errorf("service = %v, want %q", got, "notifyhub")
	}
	if got := rec["version"]; got != "v1.2.3" {
		t.Errorf("version = %v, want %q", got, "v1.2.3")
	}
	if _, ok := rec["source"]; ok {
		t.Error("source present with AddSource=false")
	}
}

func TestRedaction(t *testing.T) {
	var buf bytes.Buffer
	logger := NewWithWriter(&buf, "info", "notifyhub", "dev", false)

	logger.Info("redact",
		slog.String("authorization", "Bearer top-secret"),
		slog.String("Authorization", "Bearer capitalized"),
		slog.String("x-api-key", "key-one"),
		slog.String("X-Api-Key", "key-two"),
		slog.String("webhook_secret", "hook-one"),
		slog.String("WEBHOOK-SECRET", "hook-two"),
		slog.String("api_key", "key-three"),
		slog.Group("request",
			slog.String("authorization", "Bearer nested"),
			slog.String("x-api-key", "nested-key"),
			slog.String("method", "POST"),
			slog.Group("webhook_secret", slog.String("value", "group-secret")),
			slog.Group("inner", slog.String("webhook-secret", "deep")),
		),
	)

	rec := singleRecord(t, &buf)

	for _, key := range []string{"authorization", "Authorization", "x-api-key", "X-Api-Key", "webhook_secret", "WEBHOOK-SECRET", "api_key"} {
		if got := rec[key]; got != "[REDACTED]" {
			t.Errorf("%s = %v, want %q", key, got, "[REDACTED]")
		}
	}

	request, ok := rec["request"].(map[string]any)
	if !ok {
		t.Fatalf("request group missing or wrong type: %v", rec["request"])
	}
	if got := request["authorization"]; got != "[REDACTED]" {
		t.Errorf("request.authorization = %v, want %q", got, "[REDACTED]")
	}
	if got := request["x-api-key"]; got != "[REDACTED]" {
		t.Errorf("request.x-api-key = %v, want %q", got, "[REDACTED]")
	}
	if got := request["method"]; got != "POST" {
		t.Errorf("request.method = %v, want %q", got, "POST")
	}
	if got := request["webhook_secret"]; got != "[REDACTED]" {
		t.Errorf("request.webhook_secret = %v, want %q", got, "[REDACTED]")
	}

	inner, ok := request["inner"].(map[string]any)
	if !ok {
		t.Fatalf("request.inner group missing or wrong type: %v", request["inner"])
	}
	if got := inner["webhook-secret"]; got != "[REDACTED]" {
		t.Errorf("request.inner.webhook-secret = %v, want %q", got, "[REDACTED]")
	}

	for _, secret := range []string{"top-secret", "capitalized", "key-one", "key-two", "hook-one", "hook-two", "key-three", "nested", "nested-key", "group-secret", "deep"} {
		if strings.Contains(buf.String(), secret) {
			t.Errorf("output contains unredacted secret %q: %s", secret, buf.String())
		}
	}
}

func TestLevelFiltering(t *testing.T) {
	var buf bytes.Buffer
	logger := NewWithWriter(&buf, "info", "notifyhub", "dev", false)

	logger.Debug("suppressed")
	logger.Info("emitted")

	rec := singleRecord(t, &buf)
	if got := rec["msg"]; got != "emitted" {
		t.Errorf("msg = %v, want %q", got, "emitted")
	}
	if got := rec["level"]; got != "INFO" {
		t.Errorf("level = %v, want %q", got, "INFO")
	}
}

func TestLevelParsing(t *testing.T) {
	tests := []struct {
		level    string
		wantMsgs []string
	}{
		{level: "debug", wantMsgs: []string{"debug", "info", "warn", "error"}},
		{level: "DEBUG", wantMsgs: []string{"debug", "info", "warn", "error"}},
		{level: "info", wantMsgs: []string{"info", "warn", "error"}},
		{level: "warn", wantMsgs: []string{"warn", "error"}},
		{level: "WARN", wantMsgs: []string{"warn", "error"}},
		{level: "error", wantMsgs: []string{"error"}},
		{level: "nonsense", wantMsgs: []string{"info", "warn", "error"}},
		{level: "", wantMsgs: []string{"info", "warn", "error"}},
	}

	for _, tc := range tests {
		name := tc.level
		if name == "" {
			name = "empty"
		}
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			logger := NewWithWriter(&buf, tc.level, "notifyhub", "dev", false)

			logger.Debug("debug")
			logger.Info("info")
			logger.Warn("warn")
			logger.Error("error")

			recs := records(t, &buf)
			if len(recs) != len(tc.wantMsgs) {
				t.Fatalf("got %d records, want %d; output: %q", len(recs), len(tc.wantMsgs), buf.String())
			}
			for i, want := range tc.wantMsgs {
				if got := recs[i]["msg"]; got != want {
					t.Errorf("record %d msg = %v, want %q", i, got, want)
				}
			}
		})
	}
}

func TestAddSource(t *testing.T) {
	var buf bytes.Buffer
	logger := NewWithWriter(&buf, "info", "notifyhub", "dev", true)

	logger.Info("with source")

	rec := singleRecord(t, &buf)
	source, ok := rec["source"].(map[string]any)
	if !ok {
		t.Fatalf("source missing or wrong type: %v", rec["source"])
	}
	if fn, _ := source["function"].(string); fn == "" {
		t.Error("source.function is empty")
	}
	if file, _ := source["file"].(string); file == "" {
		t.Error("source.file is empty")
	}
}
