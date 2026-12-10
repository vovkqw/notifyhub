package main

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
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
