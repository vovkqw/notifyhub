package main

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vovkqw/notifyhub/internal/provider/webhook"
)

func fixedNow() time.Time {
	return time.Unix(1_700_000_000, 0).UTC()
}

func timestampFor(now time.Time) string {
	return strconv.FormatInt(now.Unix(), 10)
}

func testHandler(secret []byte, status int, delay time.Duration, logger *slog.Logger, now time.Time) http.Handler {
	if logger == nil {
		logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}

	return &receiverHandler{
		secret: secret,
		status: status,
		delay:  delay,
		logger: logger,
		now:    func() time.Time { return now },
	}
}

func signedRequest(body string, secret []byte, timestamp string) *http.Request {
	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body))
	req.Header.Set(webhook.HeaderTimestamp, timestamp)
	req.Header.Set(webhook.HeaderSignature, webhook.Signature(secret, timestamp, []byte(body)))
	req.Header.Set(webhook.HeaderDelivery, "delivery-123")
	req.Header.Set(webhook.HeaderAttempt, "3")
	return req
}

func serve(h http.Handler, req *http.Request) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestHandlerConfiguredStatus(t *testing.T) {
	secret := []byte("status-secret")
	now := fixedNow()

	for _, status := range []int{http.StatusOK, http.StatusBadRequest, http.StatusInternalServerError} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			h := testHandler(secret, status, 0, nil, now)
			rec := serve(h, signedRequest(`{"event":"created"}`, secret, timestampFor(now)))

			if rec.Code != status {
				t.Fatalf("status = %d, want %d", rec.Code, status)
			}
		})
	}
}

func TestHandlerRejectsTamperedBody(t *testing.T) {
	secret := []byte("tamper-secret")
	now := fixedNow()

	req := signedRequest(`{"event":"original"}`, secret, timestampFor(now))
	req.Body = io.NopCloser(strings.NewReader(`{"event":"tampered"}`))
	req.ContentLength = int64(len(`{"event":"tampered"}`))

	rec := serve(testHandler(secret, http.StatusOK, 0, nil, now), req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusBadRequest)
	}
}

func TestHandlerRejectsWrongSignature(t *testing.T) {
	secret := []byte("right-secret")
	now := fixedNow()

	req := signedRequest(`{"event":"created"}`, []byte("wrong-secret"), timestampFor(now))

	rec := serve(testHandler(secret, http.StatusOK, 0, nil, now), req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusBadRequest)
	}
}

func TestHandlerRejectsOutOfWindowTimestamp(t *testing.T) {
	secret := []byte("window-secret")
	now := fixedNow()

	tests := []struct {
		name      string
		timestamp string
	}{
		{name: "old", timestamp: timestampFor(now.Add(-6 * time.Minute))},
		{name: "future", timestamp: timestampFor(now.Add(6 * time.Minute))},
		{name: "invalid", timestamp: "not-a-number"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := signedRequest(`{"event":"created"}`, secret, tt.timestamp)

			rec := serve(testHandler(secret, http.StatusOK, 0, nil, now), req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want %d", rec.Code, http.StatusBadRequest)
			}
		})
	}
}

func TestHandlerRejectsMissingHeaders(t *testing.T) {
	secret := []byte("headers-secret")
	now := fixedNow()
	timestamp := timestampFor(now)
	body := `{"event":"created"}`

	tests := []struct {
		name  string
		build func() *http.Request
	}{
		{
			name: "no headers",
			build: func() *http.Request {
				return httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body))
			},
		},
		{
			name: "no timestamp",
			build: func() *http.Request {
				req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body))
				req.Header.Set(webhook.HeaderSignature, webhook.Signature(secret, timestamp, []byte(body)))
				return req
			},
		},
		{
			name: "no signature",
			build: func() *http.Request {
				req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body))
				req.Header.Set(webhook.HeaderTimestamp, timestamp)
				return req
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := serve(testHandler(secret, http.StatusOK, 0, nil, now), tt.build())
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want %d", rec.Code, http.StatusBadRequest)
			}
		})
	}
}

func TestHandlerRejectsNonPost(t *testing.T) {
	secret := []byte("method-secret")
	now := fixedNow()

	for _, method := range []string{http.MethodGet, http.MethodPut, http.MethodDelete} {
		t.Run(method, func(t *testing.T) {
			req := httptest.NewRequest(method, "/", strings.NewReader(`{"event":"created"}`))
			rec := serve(testHandler(secret, http.StatusOK, 0, nil, now), req)

			if rec.Code != http.StatusMethodNotAllowed {
				t.Fatalf("status = %d, want %d", rec.Code, http.StatusMethodNotAllowed)
			}
			if allow := rec.Header().Get("Allow"); allow != http.MethodPost {
				t.Fatalf("Allow = %q, want %q", allow, http.MethodPost)
			}
		})
	}
}

func TestHandlerRejectsOversizedBody(t *testing.T) {
	secret := []byte("size-secret")
	now := fixedNow()

	body := strings.Repeat("a", maxBodyBytes+1)
	req := signedRequest(body, secret, timestampFor(now))

	rec := serve(testHandler(secret, http.StatusOK, 0, nil, now), req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusRequestEntityTooLarge)
	}
}

func TestHandlerAppliesDelay(t *testing.T) {
	secret := []byte("delay-secret")
	now := fixedNow()
	delay := 20 * time.Millisecond

	start := time.Now()
	rec := serve(
		testHandler(secret, http.StatusOK, delay, nil, now),
		signedRequest(`{"event":"created"}`, secret, timestampFor(now)),
	)
	elapsed := time.Since(start)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	if elapsed < delay {
		t.Fatalf("elapsed = %s, want at least %s", elapsed, delay)
	}
}

func TestHandlerLogsMetadataOnly(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))

	secret := []byte("log-secret-value-42")
	now := fixedNow()
	timestamp := timestampFor(now)
	body := `{"event":"body-marker-7d1c"}`

	req := signedRequest(body, secret, timestamp)
	rec := serve(testHandler(secret, http.StatusOK, 0, logger, now), req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}

	logged := logs.String()
	for _, want := range []string{
		`"delivery_id":"delivery-123"`,
		`"attempt":"3"`,
		`"body_bytes":` + strconv.Itoa(len(body)),
		`"timestamp":"` + timestamp + `"`,
	} {
		if !strings.Contains(logged, want) {
			t.Fatalf("log does not contain %q: %s", want, logged)
		}
	}

	signature := req.Header.Get(webhook.HeaderSignature)
	for _, forbidden := range []string{string(secret), signature, "body-marker-7d1c", body} {
		if strings.Contains(logged, forbidden) {
			t.Fatalf("log contains forbidden value %q: %s", forbidden, logged)
		}
	}
}

func dedupLen(h *receiverHandler) int {
	h.dedupMu.Lock()
	defer h.dedupMu.Unlock()
	return len(h.dedup)
}

func TestHandlerDeduplicatesDelivery(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))

	secret := []byte("dedup-secret")
	now := fixedNow()
	body := `{"event":"created"}`
	timestamp := timestampFor(now)

	h := testHandler(secret, http.StatusInternalServerError, 0, logger, now).(*receiverHandler)

	first := serve(h, signedRequest(body, secret, timestamp))
	if first.Code != http.StatusInternalServerError {
		t.Fatalf("first status = %d, want %d", first.Code, http.StatusInternalServerError)
	}

	second := serve(h, signedRequest(body, secret, timestamp))
	if second.Code != http.StatusOK {
		t.Fatalf("duplicate status = %d, want %d", second.Code, http.StatusOK)
	}

	if got := dedupLen(h); got != 1 {
		t.Fatalf("dedup entries = %d, want 1", got)
	}

	logged := logs.String()
	if count := strings.Count(logged, `"msg":"webhook received"`); count != 1 {
		t.Fatalf("webhook received logs = %d, want 1: %s", count, logged)
	}
	if count := strings.Count(logged, `"msg":"webhook duplicate"`); count != 1 {
		t.Fatalf("webhook duplicate logs = %d, want 1: %s", count, logged)
	}

	var duplicateLine string
	for _, line := range strings.Split(logged, "\n") {
		if strings.Contains(line, `"msg":"webhook duplicate"`) {
			duplicateLine = line
		}
	}
	for _, want := range []string{
		`"delivery_id":"delivery-123"`,
		`"attempt":"3"`,
		`"duplicate":true`,
		`"original_status":500`,
	} {
		if !strings.Contains(duplicateLine, want) {
			t.Fatalf("duplicate log does not contain %q: %s", want, duplicateLine)
		}
	}

	req := signedRequest(body, secret, timestamp)
	signature := req.Header.Get(webhook.HeaderSignature)
	for _, forbidden := range []string{string(secret), signature, "body-marker", body, "body_bytes", "timestamp"} {
		if strings.Contains(duplicateLine, forbidden) {
			t.Fatalf("duplicate log contains forbidden value %q: %s", forbidden, duplicateLine)
		}
	}
}

func TestHandlerDedupDisabled(t *testing.T) {
	secret := []byte("dedup-disabled-secret")
	now := fixedNow()
	body := `{"event":"created"}`
	timestamp := timestampFor(now)

	h := testHandler(secret, http.StatusInternalServerError, 0, nil, now).(*receiverHandler)
	h.dedupDisabled = true

	first := serve(h, signedRequest(body, secret, timestamp))
	if first.Code != http.StatusInternalServerError {
		t.Fatalf("first status = %d, want %d", first.Code, http.StatusInternalServerError)
	}

	second := serve(h, signedRequest(body, secret, timestamp))
	if second.Code != http.StatusInternalServerError {
		t.Fatalf("second status = %d, want %d", second.Code, http.StatusInternalServerError)
	}

	if got := dedupLen(h); got != 0 {
		t.Fatalf("dedup entries = %d, want 0", got)
	}
}

func TestHandlerDedupTTLExpiry(t *testing.T) {
	secret := []byte("dedup-ttl-secret")
	body := `{"event":"created"}`
	current := fixedNow()

	h := testHandler(secret, http.StatusInternalServerError, 0, nil, current).(*receiverHandler)
	h.dedupTTL = time.Minute
	h.now = func() time.Time { return current }

	first := serve(h, signedRequest(body, secret, timestampFor(current)))
	if first.Code != http.StatusInternalServerError {
		t.Fatalf("first status = %d, want %d", first.Code, http.StatusInternalServerError)
	}

	duplicate := serve(h, signedRequest(body, secret, timestampFor(current)))
	if duplicate.Code != http.StatusOK {
		t.Fatalf("duplicate status = %d, want %d", duplicate.Code, http.StatusOK)
	}

	current = current.Add(h.dedupTTL + time.Second)
	afterExpiry := serve(h, signedRequest(body, secret, timestampFor(current)))
	if afterExpiry.Code != http.StatusInternalServerError {
		t.Fatalf("status after expiry = %d, want %d", afterExpiry.Code, http.StatusInternalServerError)
	}

	if got := dedupLen(h); got != 1 {
		t.Fatalf("dedup entries = %d, want 1", got)
	}
}

func TestHandlerDedupCapacityEviction(t *testing.T) {
	secret := []byte("dedup-capacity-secret")
	body := `{"event":"created"}`
	current := fixedNow()

	h := testHandler(secret, http.StatusInternalServerError, 0, nil, current).(*receiverHandler)
	h.dedupMaxEntries = 2
	h.now = func() time.Time { return current }

	for i, id := range []string{"delivery-1", "delivery-2", "delivery-3"} {
		current = fixedNow().Add(time.Duration(i) * time.Second)
		req := signedRequest(body, secret, timestampFor(current))
		req.Header.Set(webhook.HeaderDelivery, id)

		rec := serve(h, req)
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("%s status = %d, want %d", id, rec.Code, http.StatusInternalServerError)
		}
		if got := dedupLen(h); got > h.dedupMaxEntries {
			t.Fatalf("dedup entries = %d, want at most %d", got, h.dedupMaxEntries)
		}
	}

	if got := dedupLen(h); got != 2 {
		t.Fatalf("dedup entries = %d, want 2", got)
	}

	current = fixedNow().Add(4 * time.Second)
	evicted := signedRequest(body, secret, timestampFor(current))
	evicted.Header.Set(webhook.HeaderDelivery, "delivery-1")
	if rec := serve(h, evicted); rec.Code != http.StatusInternalServerError {
		t.Fatalf("evicted delivery status = %d, want %d", rec.Code, http.StatusInternalServerError)
	}

	kept := signedRequest(body, secret, timestampFor(current))
	kept.Header.Set(webhook.HeaderDelivery, "delivery-3")
	if rec := serve(h, kept); rec.Code != http.StatusOK {
		t.Fatalf("kept delivery status = %d, want %d", rec.Code, http.StatusOK)
	}

	if got := dedupLen(h); got != 2 {
		t.Fatalf("dedup entries = %d, want 2", got)
	}
}

func TestHandlerEmptyDeliveryIDNotDeduped(t *testing.T) {
	secret := []byte("dedup-empty-secret")
	now := fixedNow()
	body := `{"event":"created"}`

	h := testHandler(secret, http.StatusInternalServerError, 0, nil, now).(*receiverHandler)

	for _, id := range []string{"", "   "} {
		req := signedRequest(body, secret, timestampFor(now))
		req.Header.Set(webhook.HeaderDelivery, id)

		rec := serve(h, req)
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("status for delivery %q = %d, want %d", id, rec.Code, http.StatusInternalServerError)
		}
	}

	if got := dedupLen(h); got != 0 {
		t.Fatalf("dedup entries = %d, want 0", got)
	}
}

func TestHandlerDedupConcurrent(t *testing.T) {
	const requests = 10

	secret := []byte("dedup-concurrent-secret")
	now := fixedNow()
	body := `{"event":"created"}`
	timestamp := timestampFor(now)

	h := testHandler(secret, http.StatusInternalServerError, 0, nil, now).(*receiverHandler)

	codes := make([]int, requests)
	start := make(chan struct{})
	var wg sync.WaitGroup

	wg.Add(requests)
	for i := range requests {
		go func(index int) {
			defer wg.Done()
			<-start
			codes[index] = serve(h, signedRequest(body, secret, timestamp)).Code
		}(i)
	}

	close(start)
	wg.Wait()

	statusCounts := make(map[int]int, len(codes))
	for _, code := range codes {
		statusCounts[code]++
	}

	if got := statusCounts[http.StatusInternalServerError]; got != 1 {
		t.Fatalf("status %d count = %d, want 1: %v", http.StatusInternalServerError, got, statusCounts)
	}
	if got := statusCounts[http.StatusOK]; got != requests-1 {
		t.Fatalf("status %d count = %d, want %d: %v", http.StatusOK, got, requests-1, statusCounts)
	}
	if got := dedupLen(h); got != 1 {
		t.Fatalf("dedup entries = %d, want 1", got)
	}
}
