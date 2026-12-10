package main

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/vovkqw/notifyhub/internal/provider/webhook"
)

const (
	maxBodyBytes           = 1 << 20
	maxClockSkew           = 5 * time.Minute
	defaultDedupTTL        = time.Hour
	defaultDedupMaxEntries = 10000
)

// deliveryRecord хранит статус первой обработки доставки и время ее регистрации.
type deliveryRecord struct {
	status int
	seenAt time.Time
}

// receiverHandler проверяет подпись и имитирует ответ получателя.
type receiverHandler struct {
	secret []byte
	status int
	delay  time.Duration
	logger *slog.Logger
	now    func() time.Time

	dedupDisabled   bool
	dedupTTL        time.Duration
	dedupMaxEntries int
	dedupMu         sync.Mutex
	dedup           map[string]deliveryRecord
}

func newHandler(secret []byte, status int, delay time.Duration, dedup bool, logger *slog.Logger) http.Handler {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &receiverHandler{
		secret:          secret,
		status:          status,
		delay:           delay,
		logger:          logger,
		now:             time.Now,
		dedupDisabled:   !dedup,
		dedupTTL:        defaultDedupTTL,
		dedupMaxEntries: defaultDedupMaxEntries,
		dedup:           make(map[string]deliveryRecord),
	}
}

// dedupLimits возвращает TTL и лимит кеша с учетом значений по умолчанию.
func (h *receiverHandler) dedupLimits() (time.Duration, int) {
	ttl := h.dedupTTL
	if ttl <= 0 {
		ttl = defaultDedupTTL
	}
	maxEntries := h.dedupMaxEntries
	if maxEntries <= 0 {
		maxEntries = defaultDedupMaxEntries
	}
	return ttl, maxEntries
}

// pruneDedupLocked удаляет истекшие записи. Вызывается под dedupMu.
func (h *receiverHandler) pruneDedupLocked(now time.Time, ttl time.Duration) {
	for id, entry := range h.dedup {
		if !now.Before(entry.seenAt.Add(ttl)) {
			delete(h.dedup, id)
		}
	}
}

// evictOldestDedupLocked удаляет самую старую запись, при равенстве времени - меньший ID.
func (h *receiverHandler) evictOldestDedupLocked() {
	var oldestID string
	var oldest time.Time
	found := false
	for id, entry := range h.dedup {
		if !found || entry.seenAt.Before(oldest) || (entry.seenAt.Equal(oldest) && id < oldestID) {
			oldestID = id
			oldest = entry.seenAt
			found = true
		}
	}
	if found {
		delete(h.dedup, oldestID)
	}
}

// rememberDelivery регистрирует доставку и сообщает, является ли она дубликатом.
func (h *receiverHandler) rememberDelivery(id string, now time.Time) (bool, int) {
	ttl, maxEntries := h.dedupLimits()

	h.dedupMu.Lock()
	defer h.dedupMu.Unlock()

	if h.dedup == nil {
		h.dedup = make(map[string]deliveryRecord)
	}

	h.pruneDedupLocked(now, ttl)
	if entry, ok := h.dedup[id]; ok {
		return true, entry.status
	}

	for len(h.dedup) >= maxEntries {
		h.evictOldestDedupLocked()
	}
	h.dedup[id] = deliveryRecord{status: h.status, seenAt: now}

	return false, 0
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

	deliveryID := strings.TrimSpace(r.Header.Get(webhook.HeaderDelivery))
	if !h.dedupDisabled && deliveryID != "" {
		duplicate, originalStatus := h.rememberDelivery(deliveryID, h.now())
		if duplicate {
			// Пишем только метаданные, без секрета, подписи и тела.
			h.logger.Info(
				"webhook duplicate",
				"delivery_id", deliveryID,
				"attempt", r.Header.Get(webhook.HeaderAttempt),
				"duplicate", true,
				"original_status", originalStatus,
			)
			w.WriteHeader(http.StatusOK)
			return
		}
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
		"delivery_id", deliveryID,
		"attempt", r.Header.Get(webhook.HeaderAttempt),
		"body_bytes", len(body),
		"timestamp", timestamp,
	)

	w.WriteHeader(h.status)
}
