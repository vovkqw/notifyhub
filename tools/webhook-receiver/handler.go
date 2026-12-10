package main

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/vovkqw/notifyhub/internal/provider/webhook"
)

const (
	maxBodyBytes = 1 << 20
	maxClockSkew = 5 * time.Minute
)

// receiverHandler проверяет подпись и имитирует ответ получателя.
type receiverHandler struct {
	secret []byte
	status int
	delay  time.Duration
	logger *slog.Logger
	now    func() time.Time
}

func newHandler(secret []byte, status int, delay time.Duration, logger *slog.Logger) http.Handler {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &receiverHandler{
		secret: secret,
		status: status,
		delay:  delay,
		logger: logger,
		now:    time.Now,
	}
}

func (h *receiverHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	defer func() {
		_ = r.Body.Close()
	}()

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			return
		}
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	timestamp := r.Header.Get(webhook.HeaderTimestamp)
	signature := r.Header.Get(webhook.HeaderSignature)
	if timestamp == "" || signature == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	unixSeconds, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	delta := h.now().Sub(time.Unix(unixSeconds, 0))
	if delta > maxClockSkew || delta < -maxClockSkew {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	if !webhook.VerifySignature(h.secret, timestamp, signature, body) {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	if h.delay > 0 {
		timer := time.NewTimer(h.delay)
		defer timer.Stop()

		select {
		case <-timer.C:
		case <-r.Context().Done():
			return
		}
	}

	// Пишем только метаданные, без секрета, подписи и тела.
	h.logger.Info(
		"webhook received",
		"delivery_id", r.Header.Get(webhook.HeaderDelivery),
		"attempt", r.Header.Get(webhook.HeaderAttempt),
		"body_bytes", len(body),
		"timestamp", timestamp,
	)

	w.WriteHeader(h.status)
}
