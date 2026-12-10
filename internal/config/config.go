// Package config загружает и валидирует конфигурацию процесса из окружения.
package config

import (
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"net"
	"net/mail"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	defaultAppEnv               = "prod"
	defaultHTTPAddr             = ":8080"
	defaultGRPCAddr             = ":50051"
	defaultMetricsAddr          = ":9091"
	defaultRetryDelays          = "5s,30s,2m,10m"
	defaultLogLevel             = "info"
	defaultPollInterval         = time.Second
	defaultOutboxBatch          = 50
	defaultConcurrency          = 8
	defaultPrefetch             = 8
	defaultDeliveryTimeout      = 15 * time.Second
	defaultShutdownTimeout      = 15 * time.Second
	defaultRetention            = 168 * time.Hour
	defaultRetentionReplayAudit = 90 * 24 * time.Hour
	defaultIdempotencyTTL       = 24 * time.Hour
	defaultSampleRatio          = 0.1
	defaultDevSampleRatio       = 1.0
)

// Config описывает проверенную конфигурацию времени выполнения.
type Config struct {
	AppEnv               string
	APIKey               string
	HTTPAddr             string
	GRPCAddr             string
	GRPCReflection       bool
	MetricsAddr          string
	DatabaseURL          string
	RabbitMQURL          string
	SMTPAddr             string
	SMTPFrom             string
	SMTPTLS              string
	WebhookSecretKey     []byte
	WebhookAllowPrivate  bool
	OutboxPollInterval   time.Duration
	OutboxBatchSize      int
	RetentionOutbox      time.Duration
	RetentionReplayAudit time.Duration
	IdempotencyTTL       time.Duration
	WorkerConcurrency    int
	WorkerPrefetch       int
	RetryDelays          []time.Duration
	MaxAttempts          int
	DeliveryTimeout      time.Duration
	ShutdownTimeout      time.Duration
	OTELExporterEndpoint string
	OTELSampleRatio      float64
	LogLevel             string
	LogAddSource         bool
}

// Load читает конфигурацию из окружения. Все ошибки валидации собираются
// и возвращаются вместе.
func Load() (Config, error) {
	var (
		cfg  Config
		errs []error
	)
	add := func(err error) {
		if err != nil {
			errs = append(errs, err)
		}
	}

	cfg.AppEnv = strings.ToLower(strings.TrimSpace(getenv("APP_ENV", defaultAppEnv)))
	switch cfg.AppEnv {
	case "dev", "staging", "prod":
	default:
		add(errors.New("APP_ENV: must be one of: dev, staging, prod"))
	}

	cfg.APIKey = getenv("API_KEY", "")
	switch {
	case cfg.APIKey == "":
		add(errors.New("API_KEY: is required"))
	case len(cfg.APIKey) < 16:
		add(errors.New("API_KEY: must be at least 16 characters"))
	}

	cfg.HTTPAddr = getenv("HTTP_ADDR", defaultHTTPAddr)
	add(validateHostPort("HTTP_ADDR", cfg.HTTPAddr))

	cfg.GRPCAddr = getenv("GRPC_ADDR", defaultGRPCAddr)
	add(validateHostPort("GRPC_ADDR", cfg.GRPCAddr))

	reflection, reflectionErr := boolEnv("GRPC_REFLECTION", false)
	add(reflectionErr)
	cfg.GRPCReflection = reflection

	cfg.MetricsAddr = getenv("METRICS_ADDR", defaultMetricsAddr)
	add(validateHostPort("METRICS_ADDR", cfg.MetricsAddr))

	databaseURL, err := requiredURL("DATABASE_URL", "postgres", "postgresql")
	add(err)
	cfg.DatabaseURL = databaseURL

	rabbitMQURL, err := requiredURL("RABBITMQ_URL", "amqp", "amqps")
	add(err)
	cfg.RabbitMQURL = rabbitMQURL

	smtpAddr, err := requiredHostPort("SMTP_ADDR")
	add(err)
	cfg.SMTPAddr = smtpAddr

	smtpFrom, err := requiredMailbox("SMTP_FROM")
	add(err)
	cfg.SMTPFrom = smtpFrom

	cfg.SMTPTLS = strings.ToLower(strings.TrimSpace(getenv("SMTP_TLS", "none")))
	switch cfg.SMTPTLS {
	case "none", "starttls", "tls":
	default:
		add(errors.New("SMTP_TLS: must be one of: none, starttls, tls"))
	}
	// В prod открытая передача писем запрещена, TLS обязателен.
	if cfg.SMTPTLS == "none" && cfg.AppEnv == "prod" {
		add(errors.New("SMTP_TLS: must be starttls or tls when APP_ENV=prod"))
	}

	webhookSecret, err := webhookSecretKey()
	add(err)
	cfg.WebhookSecretKey = webhookSecret

	allowPrivate, err := boolEnv("WEBHOOK_ALLOW_PRIVATE", false)
	add(err)
	if err == nil {
		cfg.WebhookAllowPrivate = allowPrivate
		if allowPrivate && cfg.AppEnv != "dev" {
			add(errors.New("WEBHOOK_ALLOW_PRIVATE: only allowed when APP_ENV=dev"))
		}
	}

	cfg.OutboxPollInterval, err = positiveDuration("OUTBOX_POLL_INTERVAL", defaultPollInterval)
	add(err)

	cfg.OutboxBatchSize, err = positiveInt("OUTBOX_BATCH_SIZE", defaultOutboxBatch)
	add(err)

	cfg.RetentionOutbox, err = positiveDuration("RETENTION_OUTBOX", defaultRetention)
	add(err)

	cfg.RetentionReplayAudit, err = positiveDuration("RETENTION_REPLAY_AUDIT", defaultRetentionReplayAudit)
	add(err)

	cfg.IdempotencyTTL, err = positiveDuration("IDEMPOTENCY_TTL", defaultIdempotencyTTL)
	add(err)

	cfg.WorkerConcurrency, err = positiveInt("WORKER_CONCURRENCY", defaultConcurrency)
	add(err)

	cfg.WorkerPrefetch, err = positiveInt("WORKER_PREFETCH", defaultPrefetch)
	add(err)

	cfg.RetryDelays, err = retryDelays("RETRY_DELAYS", defaultRetryDelays)
	add(err)
	if err == nil {
		cfg.MaxAttempts = len(cfg.RetryDelays) + 1
	}

	cfg.DeliveryTimeout, err = positiveDuration("DELIVERY_TIMEOUT", defaultDeliveryTimeout)
	add(err)

	cfg.ShutdownTimeout, err = positiveDuration("SHUTDOWN_TIMEOUT", defaultShutdownTimeout)
	add(err)

	cfg.OTELExporterEndpoint = getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")

	sampleRatioDefault := defaultSampleRatio
	if cfg.AppEnv == "dev" {
		sampleRatioDefault = defaultDevSampleRatio
	}
	cfg.OTELSampleRatio, err = ratioEnv("OTEL_SAMPLE_RATIO", sampleRatioDefault)
	add(err)

	cfg.LogLevel = strings.ToLower(strings.TrimSpace(getenv("LOG_LEVEL", defaultLogLevel)))
	switch cfg.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		add(errors.New("LOG_LEVEL: must be one of: debug, info, warn, error"))
	}

	cfg.LogAddSource, err = boolEnv("LOG_ADD_SOURCE", false)
	add(err)

	if len(errs) > 0 {
		return Config{}, errors.Join(errs...)
	}
	return cfg, nil
}

func getenv(name, fallback string) string {
	if value, ok := os.LookupEnv(name); ok && value != "" {
		return value
	}
	return fallback
}

func requiredURL(name string, schemes ...string) (string, error) {
	raw := getenv(name, "")
	if raw == "" {
		return "", fmt.Errorf("%s: is required", name)
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("%s: parse URL: %w", name, withoutURL(err))
	}
	if parsed.Host == "" {
		return "", fmt.Errorf("%s: host is required", name)
	}
	for _, scheme := range schemes {
		if parsed.Scheme == scheme {
			return raw, nil
		}
	}
	return "", fmt.Errorf("%s: scheme must be one of: %s", name, strings.Join(schemes, ", "))
}

// withoutURL снимает обёртку *url.Error: её сообщение повторяет исходный
// URL, в котором могут быть учётные данные.
func withoutURL(err error) error {
	var urlErr *url.Error
	if errors.As(err, &urlErr) && urlErr.Err != nil {
		return urlErr.Err
	}
	return err
}

func requiredHostPort(name string) (string, error) {
	raw := getenv(name, "")
	if raw == "" {
		return "", fmt.Errorf("%s: is required", name)
	}
	host, _, err := net.SplitHostPort(raw)
	if err != nil {
		return "", fmt.Errorf("%s: invalid host:port: %w", name, err)
	}
	if host == "" {
		return "", fmt.Errorf("%s: host is required", name)
	}
	if err := validateHostPort(name, raw); err != nil {
		return "", err
	}
	return raw, nil
}

func validateHostPort(name, addr string) error {
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("%s: invalid host:port: %w", name, err)
	}
	number, err := strconv.Atoi(port)
	if err != nil || number < 1 || number > 65535 {
		return fmt.Errorf("%s: invalid port", name)
	}
	return nil
}

func requiredMailbox(name string) (string, error) {
	raw := getenv(name, "")
	if raw == "" {
		return "", fmt.Errorf("%s: is required", name)
	}
	if _, err := mail.ParseAddress(raw); err != nil {
		return "", fmt.Errorf("%s: invalid address: %w", name, err)
	}
	return raw, nil
}

func webhookSecretKey() ([]byte, error) {
	raw := getenv("WEBHOOK_SECRET_KEY", "")
	if raw == "" {
		return nil, errors.New("WEBHOOK_SECRET_KEY: is required")
	}
	key, err := base64.StdEncoding.DecodeString(raw)
	if err != nil {
		return nil, fmt.Errorf("WEBHOOK_SECRET_KEY: decode base64: %w", err)
	}
	if len(key) != 32 {
		return nil, fmt.Errorf("WEBHOOK_SECRET_KEY: decoded key must be exactly 32 bytes, got %d", len(key))
	}
	return key, nil
}

func boolEnv(name string, fallback bool) (bool, error) {
	raw := getenv(name, "")
	if raw == "" {
		return fallback, nil
	}
	value, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("%s: parse bool: %w", name, err)
	}
	return value, nil
}

func ratioEnv(name string, fallback float64) (float64, error) {
	raw := strings.TrimSpace(getenv(name, ""))
	if raw == "" {
		return fallback, nil
	}
	value, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return 0, fmt.Errorf("%s: parse float: %w", name, err)
	}
	if math.IsNaN(value) || value < 0 || value > 1 {
		return 0, fmt.Errorf("%s: must be between 0 and 1", name)
	}
	return value, nil
}

func positiveInt(name string, fallback int) (int, error) {
	raw := getenv(name, "")
	if raw == "" {
		return fallback, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("%s: parse integer: %w", name, err)
	}
	if value <= 0 {
		return 0, fmt.Errorf("%s: must be greater than zero", name)
	}
	return value, nil
}

func positiveDuration(name string, fallback time.Duration) (time.Duration, error) {
	raw := getenv(name, "")
	if raw == "" {
		return fallback, nil
	}
	value, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("%s: parse duration: %w", name, err)
	}
	if value <= 0 {
		return 0, fmt.Errorf("%s: must be greater than zero", name)
	}
	return value, nil
}

func retryDelays(name, fallback string) ([]time.Duration, error) {
	raw := getenv(name, fallback)
	parts := strings.Split(raw, ",")
	delays := make([]time.Duration, 0, len(parts))
	for i, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			return nil, fmt.Errorf("%s: empty entry at position %d", name, i+1)
		}
		delay, err := time.ParseDuration(part)
		if err != nil {
			return nil, fmt.Errorf("%s: parse duration: %w", name, err)
		}
		if delay <= 0 {
			return nil, fmt.Errorf("%s: delays must be greater than zero", name)
		}
		if i > 0 && delay <= delays[i-1] {
			return nil, fmt.Errorf("%s: delays must be strictly increasing", name)
		}
		delays = append(delays, delay)
	}
	return delays, nil
}
