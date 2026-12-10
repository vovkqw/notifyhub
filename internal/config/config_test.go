package config

import (
	"bytes"
	"encoding/base64"
	"slices"
	"strings"
	"testing"
	"time"
)

const testAPIKey = "0123456789abcdef"

func testWebhookSecret() string {
	return base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0x2a}, 32))
}

// setEnv задаёт все переменные, которые читает Load, чтобы окружение хоста
// не протекало в тест. t.Setenv восстанавливает окружение после каждого теста.
func setEnv(t *testing.T, overrides map[string]string) {
	t.Helper()

	env := map[string]string{ //nolint:gosec // только тестовые креды
		"APP_ENV":                     "staging",
		"API_KEY":                     testAPIKey,
		"HTTP_ADDR":                   "",
		"GRPC_ADDR":                   "",
		"GRPC_REFLECTION":             "",
		"METRICS_ADDR":                "",
		"DATABASE_URL":                "postgres://user:pass@localhost:5432/notifyhub?sslmode=disable",
		"RABBITMQ_URL":                "amqp://guest:guest@localhost:5672/",
		"SMTP_ADDR":                   "localhost:1025",
		"SMTP_FROM":                   "NotifyHub <no-reply@example.com>",
		"SMTP_TLS":                    "",
		"WEBHOOK_SECRET_KEY":          testWebhookSecret(),
		"WEBHOOK_ALLOW_PRIVATE":       "",
		"OUTBOX_POLL_INTERVAL":        "",
		"OUTBOX_BATCH_SIZE":           "",
		"RETENTION_OUTBOX":            "",
		"RETENTION_REPLAY_AUDIT":      "",
		"IDEMPOTENCY_TTL":             "",
		"WORKER_CONCURRENCY":          "",
		"WORKER_PREFETCH":             "",
		"RETRY_DELAYS":                "",
		"DELIVERY_TIMEOUT":            "",
		"SHUTDOWN_TIMEOUT":            "",
		"OTEL_EXPORTER_OTLP_ENDPOINT": "",
		"OTEL_SAMPLE_RATIO":           "",
		"LOG_LEVEL":                   "",
		"LOG_ADD_SOURCE":              "",
	}
	for name, value := range env {
		t.Setenv(name, value)
	}
	for name, value := range overrides {
		t.Setenv(name, value)
	}
}

func TestLoadValid(t *testing.T) {
	secret := bytes.Repeat([]byte{0x11}, 32)
	setEnv(t, map[string]string{ //nolint:gosec // только тестовые креды
		"APP_ENV":                     "staging",
		"API_KEY":                     "abcdefghijklmnopqrstuvwx",
		"HTTP_ADDR":                   "127.0.0.1:18080",
		"GRPC_ADDR":                   "127.0.0.1:19051",
		"GRPC_REFLECTION":             "true",
		"METRICS_ADDR":                "127.0.0.1:19091",
		"DATABASE_URL":                "postgresql://app:secret@db.example.com:5432/notifyhub?sslmode=require",
		"RABBITMQ_URL":                "amqps://app:secret@mq.example.com:5671/notify",
		"SMTP_ADDR":                   "smtp.example.com:587",
		"SMTP_FROM":                   "NotifyHub <notify@example.org>",
		"SMTP_TLS":                    "starttls",
		"WEBHOOK_SECRET_KEY":          base64.StdEncoding.EncodeToString(secret),
		"WEBHOOK_ALLOW_PRIVATE":       "false",
		"OUTBOX_POLL_INTERVAL":        "250ms",
		"OUTBOX_BATCH_SIZE":           "100",
		"RETENTION_OUTBOX":            "72h",
		"RETENTION_REPLAY_AUDIT":      "720h",
		"IDEMPOTENCY_TTL":             "12h",
		"WORKER_CONCURRENCY":          "4",
		"WORKER_PREFETCH":             "16",
		"RETRY_DELAYS":                "1s, 2s, 1m",
		"DELIVERY_TIMEOUT":            "3s",
		"SHUTDOWN_TIMEOUT":            "20s",
		"OTEL_EXPORTER_OTLP_ENDPOINT": "http://otel-collector:4317",
		"OTEL_SAMPLE_RATIO":           "0.25",
		"LOG_LEVEL":                   "debug",
		"LOG_ADD_SOURCE":              "true",
	})

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	if cfg.AppEnv != "staging" {
		t.Errorf("AppEnv = %q, want %q", cfg.AppEnv, "staging")
	}
	if cfg.APIKey != "abcdefghijklmnopqrstuvwx" {
		t.Errorf("APIKey = %q, want %q", cfg.APIKey, "abcdefghijklmnopqrstuvwx")
	}
	if cfg.HTTPAddr != "127.0.0.1:18080" {
		t.Errorf("HTTPAddr = %q, want %q", cfg.HTTPAddr, "127.0.0.1:18080")
	}
	if cfg.GRPCAddr != "127.0.0.1:19051" {
		t.Errorf("GRPCAddr = %q, want %q", cfg.GRPCAddr, "127.0.0.1:19051")
	}
	if !cfg.GRPCReflection {
		t.Error("GRPCReflection = false, want true")
	}
	if cfg.MetricsAddr != "127.0.0.1:19091" {
		t.Errorf("MetricsAddr = %q, want %q", cfg.MetricsAddr, "127.0.0.1:19091")
	}
	if cfg.DatabaseURL != "postgresql://app:secret@db.example.com:5432/notifyhub?sslmode=require" { //nolint:gosec // только тестовые креды
		t.Errorf("DatabaseURL = %q, want configured value", cfg.DatabaseURL)
	}
	if cfg.RabbitMQURL != "amqps://app:secret@mq.example.com:5671/notify" { //nolint:gosec // только тестовые креды
		t.Errorf("RabbitMQURL = %q, want configured value", cfg.RabbitMQURL)
	}
	if cfg.SMTPAddr != "smtp.example.com:587" {
		t.Errorf("SMTPAddr = %q, want %q", cfg.SMTPAddr, "smtp.example.com:587")
	}
	if cfg.SMTPFrom != "NotifyHub <notify@example.org>" {
		t.Errorf("SMTPFrom = %q, want %q", cfg.SMTPFrom, "NotifyHub <notify@example.org>")
	}
	if cfg.SMTPTLS != "starttls" {
		t.Errorf("SMTPTLS = %q, want %q", cfg.SMTPTLS, "starttls")
	}
	if !bytes.Equal(cfg.WebhookSecretKey, secret) {
		t.Error("WebhookSecretKey does not match the decoded env value")
	}
	if cfg.WebhookAllowPrivate {
		t.Error("WebhookAllowPrivate = true, want false")
	}
	if cfg.OutboxPollInterval != 250*time.Millisecond {
		t.Errorf("OutboxPollInterval = %v, want 250ms", cfg.OutboxPollInterval)
	}
	if cfg.OutboxBatchSize != 100 {
		t.Errorf("OutboxBatchSize = %d, want 100", cfg.OutboxBatchSize)
	}
	if cfg.RetentionOutbox != 72*time.Hour {
		t.Errorf("RetentionOutbox = %v, want 72h", cfg.RetentionOutbox)
	}
	if cfg.RetentionReplayAudit != 720*time.Hour {
		t.Errorf("RetentionReplayAudit = %v, want 720h", cfg.RetentionReplayAudit)
	}
	if cfg.IdempotencyTTL != 12*time.Hour {
		t.Errorf("IdempotencyTTL = %v, want 12h", cfg.IdempotencyTTL)
	}
	if cfg.WorkerConcurrency != 4 {
		t.Errorf("WorkerConcurrency = %d, want 4", cfg.WorkerConcurrency)
	}
	if cfg.WorkerPrefetch != 16 {
		t.Errorf("WorkerPrefetch = %d, want 16", cfg.WorkerPrefetch)
	}
	wantDelays := []time.Duration{time.Second, 2 * time.Second, time.Minute}
	if !slices.Equal(cfg.RetryDelays, wantDelays) {
		t.Errorf("RetryDelays = %v, want %v", cfg.RetryDelays, wantDelays)
	}
	if cfg.MaxAttempts != 4 {
		t.Errorf("MaxAttempts = %d, want 4", cfg.MaxAttempts)
	}
	if cfg.DeliveryTimeout != 3*time.Second {
		t.Errorf("DeliveryTimeout = %v, want 3s", cfg.DeliveryTimeout)
	}
	if cfg.ShutdownTimeout != 20*time.Second {
		t.Errorf("ShutdownTimeout = %v, want 20s", cfg.ShutdownTimeout)
	}
	if cfg.OTELExporterEndpoint != "http://otel-collector:4317" {
		t.Errorf("OTELExporterEndpoint = %q, want %q", cfg.OTELExporterEndpoint, "http://otel-collector:4317")
	}
	if cfg.OTELSampleRatio != 0.25 {
		t.Errorf("OTELSampleRatio = %v, want 0.25", cfg.OTELSampleRatio)
	}
	if cfg.LogLevel != "debug" {
		t.Errorf("LogLevel = %q, want %q", cfg.LogLevel, "debug")
	}
	if !cfg.LogAddSource {
		t.Error("LogAddSource = false, want true")
	}
}

func TestLoadDefaults(t *testing.T) {
	setEnv(t, nil)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	if cfg.HTTPAddr != ":8080" {
		t.Errorf("HTTPAddr = %q, want %q", cfg.HTTPAddr, ":8080")
	}
	if cfg.GRPCAddr != ":50051" {
		t.Errorf("GRPCAddr = %q, want %q", cfg.GRPCAddr, ":50051")
	}
	if cfg.GRPCReflection {
		t.Error("GRPCReflection = true, want false")
	}
	if cfg.MetricsAddr != ":9091" {
		t.Errorf("MetricsAddr = %q, want %q", cfg.MetricsAddr, ":9091")
	}
	if cfg.SMTPTLS != "none" {
		t.Errorf("SMTPTLS = %q, want %q", cfg.SMTPTLS, "none")
	}
	if cfg.WebhookAllowPrivate {
		t.Error("WebhookAllowPrivate = true, want false")
	}
	if cfg.OutboxPollInterval != time.Second {
		t.Errorf("OutboxPollInterval = %v, want 1s", cfg.OutboxPollInterval)
	}
	if cfg.OutboxBatchSize != 50 {
		t.Errorf("OutboxBatchSize = %d, want 50", cfg.OutboxBatchSize)
	}
	if cfg.RetentionOutbox != 168*time.Hour {
		t.Errorf("RetentionOutbox = %v, want 168h", cfg.RetentionOutbox)
	}
	if cfg.RetentionReplayAudit != 90*24*time.Hour {
		t.Errorf("RetentionReplayAudit = %v, want 2160h", cfg.RetentionReplayAudit)
	}
	if cfg.IdempotencyTTL != 24*time.Hour {
		t.Errorf("IdempotencyTTL = %v, want 24h", cfg.IdempotencyTTL)
	}
	if cfg.WorkerConcurrency != 8 {
		t.Errorf("WorkerConcurrency = %d, want 8", cfg.WorkerConcurrency)
	}
	if cfg.WorkerPrefetch != 8 {
		t.Errorf("WorkerPrefetch = %d, want 8", cfg.WorkerPrefetch)
	}
	wantDelays := []time.Duration{5 * time.Second, 30 * time.Second, 2 * time.Minute, 10 * time.Minute}
	if !slices.Equal(cfg.RetryDelays, wantDelays) {
		t.Errorf("RetryDelays = %v, want %v", cfg.RetryDelays, wantDelays)
	}
	if cfg.MaxAttempts != 5 {
		t.Errorf("MaxAttempts = %d, want 5", cfg.MaxAttempts)
	}
	if cfg.DeliveryTimeout != 15*time.Second {
		t.Errorf("DeliveryTimeout = %v, want 15s", cfg.DeliveryTimeout)
	}
	if cfg.ShutdownTimeout != 15*time.Second {
		t.Errorf("ShutdownTimeout = %v, want 15s", cfg.ShutdownTimeout)
	}
	if cfg.OTELExporterEndpoint != "" {
		t.Errorf("OTELExporterEndpoint = %q, want empty", cfg.OTELExporterEndpoint)
	}
	if cfg.OTELSampleRatio != 0.1 {
		t.Errorf("OTELSampleRatio = %v, want 0.1", cfg.OTELSampleRatio)
	}
	if cfg.LogLevel != "info" {
		t.Errorf("LogLevel = %q, want %q", cfg.LogLevel, "info")
	}
	if cfg.LogAddSource {
		t.Error("LogAddSource = true, want false")
	}
}

func TestLoadOTELSampleRatio(t *testing.T) {
	tests := []struct {
		name   string
		appEnv string
		value  string
		want   float64
	}{
		{
			name:   "dev default",
			appEnv: "dev",
			value:  "",
			want:   1,
		},
		{
			name:   "prod default",
			appEnv: "prod",
			value:  "",
			want:   0.1,
		},
		{
			name:   "staging default",
			appEnv: "staging",
			value:  "",
			want:   0.1,
		},
		{
			name:   "custom",
			appEnv: "staging",
			value:  "0.25",
			want:   0.25,
		},
		{
			name:   "zero",
			appEnv: "staging",
			value:  "0",
			want:   0,
		},
		{
			name:   "one",
			appEnv: "staging",
			value:  "1",
			want:   1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setEnv(t, map[string]string{
				"APP_ENV":           tt.appEnv,
				"OTEL_SAMPLE_RATIO": tt.value,
				"SMTP_TLS":          "tls",
			})
			cfg, err := Load()
			if err != nil {
				t.Fatalf("Load() error = %v", err)
			}
			if cfg.OTELSampleRatio != tt.want {
				t.Errorf("OTELSampleRatio = %v, want %v", cfg.OTELSampleRatio, tt.want)
			}
		})
	}
}

func TestLoadInvalidOTELSampleRatio(t *testing.T) {
	tests := []struct {
		name  string
		value string
	}{
		{
			name:  "negative",
			value: "-0.1",
		},
		{
			name:  "above one",
			value: "1.1",
		},
		{
			name:  "malformed",
			value: "half",
		},
		{
			name:  "NaN",
			value: "NaN",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setEnv(t, map[string]string{"OTEL_SAMPLE_RATIO": tt.value})
			_, err := Load()
			if err == nil {
				t.Fatal("Load() error = nil, want error")
			}
			if !strings.Contains(err.Error(), "OTEL_SAMPLE_RATIO") {
				t.Errorf("Load() error = %q, want it to name OTEL_SAMPLE_RATIO", err)
			}
		})
	}
}

func TestLoadInvalidRetentionReplayAudit(t *testing.T) {
	tests := []struct {
		name  string
		value string
	}{
		{
			name:  "zero",
			value: "0s",
		},
		{
			name:  "negative",
			value: "-1h",
		},
		{
			name:  "malformed",
			value: "90d",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setEnv(t, map[string]string{"RETENTION_REPLAY_AUDIT": tt.value})
			_, err := Load()
			if err == nil {
				t.Fatal("Load() error = nil, want error")
			}
			if !strings.Contains(err.Error(), "RETENTION_REPLAY_AUDIT") {
				t.Errorf("Load() error = %q, want it to name RETENTION_REPLAY_AUDIT", err)
			}
		})
	}
}

func TestLoadMissingOrEmptyRequired(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		want string
	}{
		{
			name: "empty API_KEY",
			env:  map[string]string{"API_KEY": ""},
			want: "API_KEY",
		},
		{
			name: "short API_KEY",
			env:  map[string]string{"API_KEY": "too-short"},
			want: "API_KEY",
		},
		{
			name: "empty WEBHOOK_SECRET_KEY",
			env:  map[string]string{"WEBHOOK_SECRET_KEY": ""},
			want: "WEBHOOK_SECRET_KEY",
		},
		{
			name: "empty SMTP_ADDR",
			env:  map[string]string{"SMTP_ADDR": ""},
			want: "SMTP_ADDR",
		},
		{
			name: "empty SMTP_FROM",
			env:  map[string]string{"SMTP_FROM": ""},
			want: "SMTP_FROM",
		},
		{
			name: "empty DATABASE_URL",
			env:  map[string]string{"DATABASE_URL": ""},
			want: "DATABASE_URL",
		},
		{
			name: "empty RABBITMQ_URL",
			env:  map[string]string{"RABBITMQ_URL": ""},
			want: "RABBITMQ_URL",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setEnv(t, tt.env)
			_, err := Load()
			if err == nil {
				t.Fatalf("Load() error = nil, want error naming %s", tt.want)
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("Load() error = %q, want it to name %s", err, tt.want)
			}
		})
	}
}

func TestLoadInvalidWebhookSecret(t *testing.T) {
	tests := []struct {
		name  string
		value string
	}{
		{
			name:  "invalid base64",
			value: "not-base64!",
		},
		{
			name:  "wrong decoded length",
			value: base64.StdEncoding.EncodeToString([]byte("0123456789abcdef")),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setEnv(t, map[string]string{"WEBHOOK_SECRET_KEY": tt.value})
			_, err := Load()
			if err == nil {
				t.Fatal("Load() error = nil, want error")
			}
			if !strings.Contains(err.Error(), "WEBHOOK_SECRET_KEY") {
				t.Errorf("Load() error = %q, want it to name WEBHOOK_SECRET_KEY", err)
			}
		})
	}
}

func TestLoadInvalidRetryDelays(t *testing.T) {
	tests := []struct {
		name  string
		value string
	}{
		{
			name:  "duplicate delays",
			value: "5s,30s,30s",
		},
		{
			name:  "decreasing delays",
			value: "10s,5s",
		},
		{
			name:  "malformed duration",
			value: "5s,30x",
		},
		{
			name:  "empty entry",
			value: "5s,,2m",
		},
		{
			name:  "zero delay",
			value: "0s,1s",
		},
		{
			name:  "negative delay",
			value: "-1s,1s",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setEnv(t, map[string]string{"RETRY_DELAYS": tt.value})
			_, err := Load()
			if err == nil {
				t.Fatal("Load() error = nil, want error")
			}
			if !strings.Contains(err.Error(), "RETRY_DELAYS") {
				t.Errorf("Load() error = %q, want it to name RETRY_DELAYS", err)
			}
		})
	}
}

func TestLoadWebhookAllowPrivate(t *testing.T) {
	t.Run("rejected outside dev", func(t *testing.T) {
		for _, appEnv := range []string{"staging", "prod"} {
			setEnv(t, map[string]string{
				"APP_ENV":               appEnv,
				"WEBHOOK_ALLOW_PRIVATE": "true",
			})
			_, err := Load()
			if err == nil {
				t.Fatalf("Load() error = nil with APP_ENV=%s, want error", appEnv)
			}
			if !strings.Contains(err.Error(), "WEBHOOK_ALLOW_PRIVATE") {
				t.Errorf("Load() error = %q, want it to name WEBHOOK_ALLOW_PRIVATE", err)
			}
		}
	})

	t.Run("accepted in dev", func(t *testing.T) {
		setEnv(t, map[string]string{
			"APP_ENV":               "dev",
			"WEBHOOK_ALLOW_PRIVATE": "true",
		})
		cfg, err := Load()
		if err != nil {
			t.Fatalf("Load() error = %v", err)
		}
		if !cfg.WebhookAllowPrivate {
			t.Error("WebhookAllowPrivate = false, want true")
		}
	})

	t.Run("invalid bool", func(t *testing.T) {
		setEnv(t, map[string]string{"WEBHOOK_ALLOW_PRIVATE": "yes"})
		_, err := Load()
		if err == nil {
			t.Fatal("Load() error = nil, want error")
		}
		if !strings.Contains(err.Error(), "WEBHOOK_ALLOW_PRIVATE") {
			t.Errorf("Load() error = %q, want it to name WEBHOOK_ALLOW_PRIVATE", err)
		}
	})
}

func TestLoadInvalidURLScheme(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		want string
	}{
		{
			name: "database",
			env:  map[string]string{"DATABASE_URL": "mysql://user:pass@localhost:3306/notifyhub"}, //nolint:gosec // только тестовые креды
			want: "DATABASE_URL",
		},
		{
			name: "rabbitmq",
			env:  map[string]string{"RABBITMQ_URL": "http://localhost:5672/"},
			want: "RABBITMQ_URL",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setEnv(t, tt.env)
			_, err := Load()
			if err == nil {
				t.Fatalf("Load() error = nil, want error naming %s", tt.want)
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("Load() error = %q, want it to name %s", err, tt.want)
			}
		})
	}
}

func TestLoadInvalidSMTPFrom(t *testing.T) {
	tests := []struct {
		name  string
		value string
	}{
		{
			name:  "not an address",
			value: "not-an-email",
		},
		{
			name:  "multiple addresses",
			value: "one@example.com, two@example.com",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setEnv(t, map[string]string{"SMTP_FROM": tt.value})
			_, err := Load()
			if err == nil {
				t.Fatal("Load() error = nil, want error")
			}
			if !strings.Contains(err.Error(), "SMTP_FROM") {
				t.Errorf("Load() error = %q, want it to name SMTP_FROM", err)
			}
		})
	}
}

func TestLoadInvalidHostPort(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		want string
	}{
		{
			name: "missing port",
			env:  map[string]string{"HTTP_ADDR": "localhost"},
			want: "HTTP_ADDR",
		},
		{
			name: "non-numeric port",
			env:  map[string]string{"HTTP_ADDR": "localhost:http"},
			want: "HTTP_ADDR",
		},
		{
			name: "zero port",
			env:  map[string]string{"HTTP_ADDR": "localhost:0"},
			want: "HTTP_ADDR",
		},
		{
			name: "smtp host missing",
			env:  map[string]string{"SMTP_ADDR": ":1025"},
			want: "SMTP_ADDR",
		},
		{
			name: "smtp port out of range",
			env:  map[string]string{"SMTP_ADDR": "localhost:70000"},
			want: "SMTP_ADDR",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setEnv(t, tt.env)
			_, err := Load()
			if err == nil {
				t.Fatalf("Load() error = nil, want error naming %s", tt.want)
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("Load() error = %q, want it to name %s", err, tt.want)
			}
		})
	}
}

func TestLoadInvalidURLHost(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		want string
	}{
		{
			name: "database host missing",
			env:  map[string]string{"DATABASE_URL": "postgres:///notifyhub"},
			want: "DATABASE_URL",
		},
		{
			name: "rabbitmq host missing",
			env:  map[string]string{"RABBITMQ_URL": "amqp:///"},
			want: "RABBITMQ_URL",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setEnv(t, tt.env)
			_, err := Load()
			if err == nil {
				t.Fatalf("Load() error = nil, want error naming %s", tt.want)
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("Load() error = %q, want it to name %s", err, tt.want)
			}
		})
	}
}

func TestLoadInvalidSMTPTLS(t *testing.T) {
	t.Run("invalid value", func(t *testing.T) {
		setEnv(t, map[string]string{"SMTP_TLS": "ssl"})
		_, err := Load()
		if err == nil {
			t.Fatal("Load() error = nil, want error")
		}
		if !strings.Contains(err.Error(), "SMTP_TLS") {
			t.Errorf("Load() error = %q, want it to name SMTP_TLS", err)
		}
	})

	t.Run("none in prod", func(t *testing.T) {
		setEnv(t, map[string]string{"APP_ENV": "prod", "SMTP_TLS": "none"})
		_, err := Load()
		if err == nil {
			t.Fatal("Load() error = nil, want error")
		}
		if !strings.Contains(err.Error(), "SMTP_TLS") {
			t.Errorf("Load() error = %q, want it to name SMTP_TLS", err)
		}
		if !strings.Contains(err.Error(), "tls") {
			t.Errorf("Load() error = %q, want it to require TLS", err)
		}
	})
}

func TestLoadNormalizesLogLevel(t *testing.T) {
	setEnv(t, map[string]string{"LOG_LEVEL": " DEBUG "})

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.LogLevel != "debug" {
		t.Errorf("LogLevel = %q, want %q", cfg.LogLevel, "debug")
	}
}

func TestLoadCollectsAllErrors(t *testing.T) {
	setEnv(t, map[string]string{
		"APP_ENV":            "qa",
		"API_KEY":            "",
		"WEBHOOK_SECRET_KEY": "",
		"SMTP_ADDR":          "missing-port",
		"LOG_LEVEL":          "verbose",
		"OUTBOX_BATCH_SIZE":  "0",
	})

	_, err := Load()
	if err == nil {
		t.Fatal("Load() error = nil, want error")
	}
	for _, name := range []string{"APP_ENV", "API_KEY", "WEBHOOK_SECRET_KEY", "SMTP_ADDR", "LOG_LEVEL", "OUTBOX_BATCH_SIZE"} {
		if !strings.Contains(err.Error(), name) {
			t.Errorf("Load() error = %q, want it to name %s", err, name)
		}
	}
}
