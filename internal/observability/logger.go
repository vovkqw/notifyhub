// Package observability даёт структурированное логирование; здесь же появятся
// трассировка и метрики.
package observability

import (
	"context"
	"io"
	"log/slog"
	"os"
	"strings"
)

// New возвращает JSON-логгер, который пишет в stdout.
func New(level, service, version string) *slog.Logger {
	return NewWithWriter(os.Stdout, level, service, version, false)
}

// NewWithWriter собирает JSON-логгер, который пишет в w. Нужен, чтобы тесты
// перехватывали вывод, не трогая глобальное состояние.
func NewWithWriter(w io.Writer, level, service, version string, addSource bool) *slog.Logger {
	// LevelVar позволяет менять уровень уже после сборки обработчика.
	lv := new(slog.LevelVar)
	lv.Set(parseLevel(level))

	opts := &slog.HandlerOptions{
		AddSource: addSource,
		Level:     lv,
	}

	handler := redactingHandler{Handler: slog.NewJSONHandler(w, opts)}

	return slog.New(handler).With(
		slog.String("service", service),
		slog.String("version", version),
	)
}

func parseLevel(level string) slog.Level {
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

type redactingHandler struct {
	slog.Handler
}

func (h redactingHandler) Handle(ctx context.Context, record slog.Record) error {
	redacted := slog.NewRecord(record.Time, record.Level, record.Message, record.PC)
	record.Attrs(func(attr slog.Attr) bool {
		redacted.AddAttrs(redactAttr(attr))
		return true
	})
	return h.Handler.Handle(ctx, redacted)
}

func (h redactingHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	redacted := make([]slog.Attr, len(attrs))
	for i, attr := range attrs {
		redacted[i] = redactAttr(attr)
	}
	return redactingHandler{Handler: h.Handler.WithAttrs(redacted)}
}

func (h redactingHandler) WithGroup(name string) slog.Handler {
	return redactingHandler{Handler: h.Handler.WithGroup(name)}
}

func redactAttr(attr slog.Attr) slog.Attr {
	if sensitiveKey(attr.Key) {
		return slog.String(attr.Key, "[REDACTED]")
	}
	if attr.Value.Kind() != slog.KindGroup {
		return attr
	}

	attrs := attr.Value.Group()
	redacted := make([]slog.Attr, len(attrs))
	for i, child := range attrs {
		redacted[i] = redactAttr(child)
	}
	return slog.Attr{Key: attr.Key, Value: slog.GroupValue(redacted...)}
}

func sensitiveKey(key string) bool {
	switch strings.ToLower(key) {
	case "authorization", "x-api-key", "api_key", "webhook_secret", "webhook-secret":
		return true
	default:
		return false
	}
}
