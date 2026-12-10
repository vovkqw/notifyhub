package webhook

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	webhookguard "github.com/vovkqw/notifyhub/internal/webhook"
)

type capturedRequest struct {
	method string
	path   string
	header http.Header
	body   []byte
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

func testMessage(target string) WebhookMessage {
	return WebhookMessage{
		EndpointID:     uuid.MustParse("11111111-1111-1111-1111-111111111111"),
		URL:            target,
		Secret:         []byte("secret-marker-91ab"),
		Body:           []byte(`{"marker":"body-marker-7f3c","value":42}`),
		MessageID:      uuid.MustParse("22222222-2222-2222-2222-222222222222"),
		Attempt:        3,
		NotificationID: uuid.MustParse("33333333-3333-3333-3333-333333333333"),
	}
}

func newTestSender(t *testing.T, cfg Config) *HTTPSender {
	t.Helper()

	cfg.AllowPrivate = true
	sender, err := NewSender(cfg)
	if err != nil {
		t.Fatalf("NewSender() error = %v", err)
	}
	return sender
}

func capture(t *testing.T, request *http.Request) capturedRequest {
	t.Helper()

	body, err := io.ReadAll(request.Body)
	if err != nil {
		t.Fatalf("read request body: %v", err)
	}
	return capturedRequest{
		method: request.Method,
		path:   request.URL.Path,
		header: request.Header.Clone(),
		body:   body,
	}
}

func requireProviderError(t *testing.T, err error) *ProviderError {
	t.Helper()

	if err == nil {
		t.Fatal("Send() error = nil, want error")
	}
	var providerErr *ProviderError
	if !errors.As(err, &providerErr) {
		t.Fatalf("Send() error = %T %v, want *ProviderError", err, err)
	}
	return providerErr
}

func assertLogsSafe(t *testing.T, logs string, message WebhookMessage, signature string) {
	t.Helper()

	values := []string{
		string(message.Secret),
		hex.EncodeToString(message.Secret),
		string(message.Body),
		"body-marker-7f3c",
	}
	if signature != "" {
		values = append(values, signature, strings.TrimPrefix(signature, signaturePrefix))
	}
	for _, value := range values {
		if value == "" {
			continue
		}
		if strings.Contains(logs, value) {
			t.Fatalf("logs contain sensitive value %q:\n%s", value, logs)
		}
	}
}

// deliveryLogRecords декодирует записи доставки, пропуская предупреждение guard.
func deliveryLogRecords(t *testing.T, logs string) []map[string]any {
	t.Helper()

	var records []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(logs), "\n") {
		if line == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("decode log record: %v\n%s", err, line)
		}
		if record["msg"] == "webhook guard: private addresses are allowed" {
			continue
		}
		records = append(records, record)
	}
	return records
}

func TestSendSuccess(t *testing.T) {
	for _, status := range []int{http.StatusOK, http.StatusNoContent} {
		t.Run(fmt.Sprintf("%d", status), func(t *testing.T) {
			var mu sync.Mutex
			captures := make([]capturedRequest, 0, 2)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				request := capture(t, r)
				mu.Lock()
				captures = append(captures, request)
				mu.Unlock()
				w.WriteHeader(status)
			}))
			defer server.Close()

			var logs bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&logs, nil))
			sender := newTestSender(t, Config{Timeout: 2 * time.Second, Logger: logger})
			sender.now = func() time.Time { return time.Unix(1700000000, 0) }

			message := testMessage(server.URL)
			for range 2 {
				result, err := sender.Send(context.Background(), message)
				if err != nil {
					t.Fatalf("Send() error = %v", err)
				}
				if result.ProviderStatus != status {
					t.Fatalf("ProviderStatus = %d, want %d", result.ProviderStatus, status)
				}
				if result.Duration < 0 {
					t.Fatalf("Duration = %v, want non-negative", result.Duration)
				}
			}

			mu.Lock()
			got := append([]capturedRequest(nil), captures...)
			mu.Unlock()
			if len(got) != 2 {
				t.Fatalf("requests = %d, want 2", len(got))
			}

			expectedSignature := Signature(message.Secret, "1700000000", message.Body)
			var delivery string
			for i, request := range got {
				if request.method != http.MethodPost {
					t.Fatalf("request %d method = %q, want POST", i, request.method)
				}
				if request.header.Get("Content-Type") != "application/json" {
					t.Fatalf(
						"request %d Content-Type = %q",
						i,
						request.header.Get("Content-Type"),
					)
				}
				if request.header.Get(HeaderAttempt) != "3" {
					t.Fatalf("request %d attempt = %q", i, request.header.Get(HeaderAttempt))
				}
				if request.header.Get(HeaderTimestamp) != "1700000000" {
					t.Fatalf("request %d timestamp = %q", i, request.header.Get(HeaderTimestamp))
				}
				if !bytes.Equal(request.body, message.Body) {
					t.Fatalf("request %d body = %q, want %q", i, request.body, message.Body)
				}
				if !VerifySignature(
					message.Secret,
					request.header.Get(HeaderTimestamp),
					request.header.Get(HeaderSignature),
					request.body,
				) {
					t.Fatalf("request %d signature does not verify", i)
				}
				if request.header.Get(HeaderSignature) != expectedSignature {
					t.Fatalf(
						"request %d signature = %q, want %q",
						i,
						request.header.Get(HeaderSignature),
						expectedSignature,
					)
				}

				currentDelivery := request.header.Get(HeaderDelivery)
				if currentDelivery != message.MessageID.String() {
					t.Fatalf("request %d delivery = %q", i, currentDelivery)
				}
				if i == 0 {
					delivery = currentDelivery
				} else if currentDelivery != delivery {
					t.Fatalf("delivery changed between sends: %q != %q", currentDelivery, delivery)
				}
			}

			records := deliveryLogRecords(t, logs.String())
			if len(records) != 2 {
				t.Fatalf("log records = %d, want 2:\n%s", len(records), logs.String())
			}
			for _, record := range records {
				if record["endpoint_id"] != message.EndpointID.String() {
					t.Fatalf("log endpoint_id = %v", record["endpoint_id"])
				}
				if record["notification_id"] != message.NotificationID.String() {
					t.Fatalf("log notification_id = %v", record["notification_id"])
				}
				if record["message_id"] != message.MessageID.String() {
					t.Fatalf("log message_id = %v", record["message_id"])
				}
				if record["attempt"] != float64(message.Attempt) {
					t.Fatalf("log attempt = %v", record["attempt"])
				}
				if record["provider_status"] != float64(status) {
					t.Fatalf("log provider_status = %v", record["provider_status"])
				}
				if _, ok := record["error"]; ok {
					t.Fatalf("success log contains error field: %v", record)
				}
			}
			assertLogsSafe(t, logs.String(), message, got[0].header.Get(HeaderSignature))
		})
	}
}

func TestSendRetryStability(t *testing.T) {
	var mu sync.Mutex
	captures := make([]capturedRequest, 0, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		request := capture(t, r)
		mu.Lock()
		captures = append(captures, request)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	sender := newTestSender(t, Config{Timeout: time.Second})
	current := time.Unix(1700000000, 0)
	sender.now = func() time.Time { return current }

	message := testMessage(server.URL)
	if _, err := sender.Send(context.Background(), message); err != nil {
		t.Fatalf("first Send() error = %v", err)
	}
	current = current.Add(time.Second)
	if _, err := sender.Send(context.Background(), message); err != nil {
		t.Fatalf("second Send() error = %v", err)
	}

	mu.Lock()
	got := append([]capturedRequest(nil), captures...)
	mu.Unlock()
	if len(got) != 2 {
		t.Fatalf("requests = %d, want 2", len(got))
	}
	if got[0].header.Get(HeaderDelivery) != got[1].header.Get(HeaderDelivery) {
		t.Fatal("delivery ID changed between retries")
	}
	if got[0].header.Get(HeaderTimestamp) == got[1].header.Get(HeaderTimestamp) {
		t.Fatal("timestamp did not change with time")
	}
	if got[0].header.Get(HeaderSignature) == got[1].header.Get(HeaderSignature) {
		t.Fatal("signature did not change with timestamp")
	}
	for i, request := range got {
		if !VerifySignature(
			message.Secret,
			request.header.Get(HeaderTimestamp),
			request.header.Get(HeaderSignature),
			request.body,
		) {
			t.Fatalf("request %d signature does not verify", i)
		}
	}
}

func TestSendStatusClassification(t *testing.T) {
	tests := []struct {
		status    int
		wantErr   bool
		wantClass Class
	}{
		{status: http.StatusOK},
		{status: http.StatusNoContent},
		{status: http.StatusMovedPermanently, wantErr: true, wantClass: Permanent},
		{status: http.StatusBadRequest, wantErr: true, wantClass: Permanent},
		{status: http.StatusNotFound, wantErr: true, wantClass: Permanent},
		{status: http.StatusRequestTimeout, wantErr: true, wantClass: Transient},
		{status: http.StatusTooEarly, wantErr: true, wantClass: Transient},
		{status: http.StatusTooManyRequests, wantErr: true, wantClass: Transient},
		{status: http.StatusInternalServerError, wantErr: true, wantClass: Transient},
		{status: http.StatusServiceUnavailable, wantErr: true, wantClass: Transient},
	}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("%d", tt.status), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tt.status)
				if tt.wantErr {
					_, _ = io.WriteString(w, "provider rejected")
				}
			}))
			defer server.Close()

			sender := newTestSender(t, Config{Timeout: time.Second})
			result, err := sender.Send(context.Background(), testMessage(server.URL))
			if result.ProviderStatus != tt.status {
				t.Fatalf("ProviderStatus = %d, want %d", result.ProviderStatus, tt.status)
			}
			if result.Duration < 0 {
				t.Fatalf("Duration = %v, want non-negative", result.Duration)
			}
			if !tt.wantErr {
				if err != nil {
					t.Fatalf("Send() error = %v", err)
				}
				return
			}

			providerErr := requireProviderError(t, err)
			if providerErr.Class != tt.wantClass {
				t.Fatalf("Class = %v, want %v", providerErr.Class, tt.wantClass)
			}
			if providerErr.StatusCode != tt.status {
				t.Fatalf("StatusCode = %d, want %d", providerErr.StatusCode, tt.status)
			}
			if !strings.Contains(providerErr.Message, "provider rejected") {
				t.Fatalf("Message = %q, want response body", providerErr.Message)
			}
		})
	}
}

func TestSendErrorBodyTruncated(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, strings.Repeat("x", 5000))
	}))
	defer server.Close()

	sender := newTestSender(t, Config{Timeout: time.Second})
	_, err := sender.Send(context.Background(), testMessage(server.URL))
	providerErr := requireProviderError(t, err)
	if len(providerErr.Message) != maxErrorMessage {
		t.Fatalf("Message length = %d, want %d", len(providerErr.Message), maxErrorMessage)
	}
	if providerErr.Message != strings.Repeat("x", maxErrorMessage) {
		t.Fatal("Message is not the truncated response body")
	}
}

func TestSendTimeout(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
		time.Sleep(500 * time.Millisecond)
	}))
	defer server.Close()

	sender := newTestSender(t, Config{Timeout: 100 * time.Millisecond})
	started := time.Now()
	result, err := sender.Send(context.Background(), testMessage(server.URL))
	elapsed := time.Since(started)

	if elapsed > time.Second {
		t.Fatalf("Send() took %v, want prompt timeout", elapsed)
	}
	if result.ProviderStatus != 0 {
		t.Fatalf("ProviderStatus = %d, want 0", result.ProviderStatus)
	}
	providerErr := requireProviderError(t, err)
	if providerErr.Class != Transient {
		t.Fatalf("Class = %v, want Transient", providerErr.Class)
	}
	if providerErr.StatusCode != 0 {
		t.Fatalf("StatusCode = %d, want 0", providerErr.StatusCode)
	}
	if providerErr.Message == "" {
		t.Fatal("Message is empty")
	}
}

func TestSendRedirectSameHost(t *testing.T) {
	var mu sync.Mutex
	requests := 0
	var final capturedRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		request := capture(t, r)
		mu.Lock()
		requests++
		current := requests
		if current > MaxRedirects {
			final = request
		}
		mu.Unlock()

		if current <= MaxRedirects {
			w.Header().Set("Location", fmt.Sprintf("/hop-%d", current))
			w.WriteHeader(http.StatusTemporaryRedirect)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	sender := newTestSender(t, Config{Timeout: time.Second})
	sender.now = func() time.Time { return time.Unix(1700000000, 0) }
	message := testMessage(server.URL)
	result, err := sender.Send(context.Background(), message)
	if err != nil {
		t.Fatalf("Send() error = %v", err)
	}
	if result.ProviderStatus != http.StatusOK {
		t.Fatalf("ProviderStatus = %d, want %d", result.ProviderStatus, http.StatusOK)
	}

	mu.Lock()
	got := requests
	finalRequest := final
	mu.Unlock()
	if got != MaxRedirects+1 {
		t.Fatalf("requests = %d, want %d", got, MaxRedirects+1)
	}
	if finalRequest.method != http.MethodPost {
		t.Fatalf("final method = %q, want POST", finalRequest.method)
	}
	if !bytes.Equal(finalRequest.body, message.Body) {
		t.Fatalf("final body = %q, want %q", finalRequest.body, message.Body)
	}
	if finalRequest.header.Get(HeaderDelivery) != message.MessageID.String() {
		t.Fatalf("final delivery = %q", finalRequest.header.Get(HeaderDelivery))
	}
	if finalRequest.header.Get("Content-Type") != "application/json" {
		t.Fatalf("final Content-Type = %q", finalRequest.header.Get("Content-Type"))
	}
	if !VerifySignature(
		message.Secret,
		finalRequest.header.Get(HeaderTimestamp),
		finalRequest.header.Get(HeaderSignature),
		finalRequest.body,
	) {
		t.Fatal("final signature does not verify")
	}
}

func TestSendRedirectLimit(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.Header().Set("Location", "/next")
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	defer server.Close()

	sender := newTestSender(t, Config{Timeout: time.Second})
	result, err := sender.Send(context.Background(), testMessage(server.URL))
	if !errors.Is(err, ErrRedirect) {
		t.Fatalf("Send() error = %v, want ErrRedirect", err)
	}
	providerErr := requireProviderError(t, err)
	if providerErr.Class != Permanent {
		t.Fatalf("Class = %v, want Permanent", providerErr.Class)
	}
	if providerErr.StatusCode != 0 {
		t.Fatalf("StatusCode = %d, want 0", providerErr.StatusCode)
	}
	if result.ProviderStatus != 0 {
		t.Fatalf("ProviderStatus = %d, want 0", result.ProviderStatus)
	}
	if got := requests.Load(); got != MaxRedirects+1 {
		t.Fatalf("requests = %d, want %d", got, MaxRedirects+1)
	}
}

func TestSendRedirectCrossHost(t *testing.T) {
	var targetRequests atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		targetRequests.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", target.URL+"/hook")
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	defer server.Close()

	sender := newTestSender(t, Config{Timeout: time.Second})
	_, err := sender.Send(context.Background(), testMessage(server.URL))
	if !errors.Is(err, ErrRedirect) {
		t.Fatalf("Send() error = %v, want ErrRedirect", err)
	}
	providerErr := requireProviderError(t, err)
	if providerErr.Class != Permanent {
		t.Fatalf("Class = %v, want Permanent", providerErr.Class)
	}
	if providerErr.StatusCode != 0 {
		t.Fatalf("StatusCode = %d, want 0", providerErr.StatusCode)
	}
	if got := targetRequests.Load(); got != 0 {
		t.Fatalf("cross-host target requests = %d, want 0", got)
	}
}

func TestSendRedirectMethodChange(t *testing.T) {
	var finalRequests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/final" {
			finalRequests.Add(1)
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("Location", "/final")
		w.WriteHeader(http.StatusFound)
	}))
	defer server.Close()

	sender := newTestSender(t, Config{Timeout: time.Second})
	_, err := sender.Send(context.Background(), testMessage(server.URL))
	if !errors.Is(err, ErrRedirect) {
		t.Fatalf("Send() error = %v, want ErrRedirect", err)
	}
	providerErr := requireProviderError(t, err)
	if providerErr.Class != Permanent {
		t.Fatalf("Class = %v, want Permanent", providerErr.Class)
	}
	if got := finalRequests.Load(); got != 0 {
		t.Fatalf("final requests = %d, want 0", got)
	}
}

type countingBody struct {
	remaining int
	read      int
	closed    bool
}

func (b *countingBody) Read(p []byte) (int, error) {
	if b.remaining == 0 {
		return 0, io.EOF
	}
	n := len(p)
	if n > b.remaining {
		n = b.remaining
	}
	for i := range p[:n] {
		p[i] = 'x'
	}
	b.remaining -= n
	b.read += n
	return n, nil
}

func (b *countingBody) Close() error {
	b.closed = true
	return nil
}

func TestSendResponseLimit(t *testing.T) {
	for _, status := range []int{http.StatusOK, http.StatusServiceUnavailable} {
		t.Run(fmt.Sprintf("%d", status), func(t *testing.T) {
			body := &countingBody{remaining: MaxResponseBytes + 4096}
			transport := roundTripFunc(func(request *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: status,
					Status:     fmt.Sprintf("%d %s", status, http.StatusText(status)),
					Header:     make(http.Header),
					Body:       body,
					Request:    request,
				}, nil
			})

			sender := newTestSender(t, Config{Timeout: time.Second, Transport: transport})
			result, err := sender.Send(context.Background(), testMessage("http://example.com/hook"))
			if body.read > MaxResponseBytes {
				t.Fatalf("read %d bytes, want at most %d", body.read, MaxResponseBytes)
			}
			if !body.closed {
				t.Fatal("response body was not closed")
			}
			if result.ProviderStatus != status {
				t.Fatalf("ProviderStatus = %d, want %d", result.ProviderStatus, status)
			}
			if status == http.StatusOK {
				if err != nil {
					t.Fatalf("Send() error = %v", err)
				}
				return
			}

			providerErr := requireProviderError(t, err)
			if providerErr.Class != Transient {
				t.Fatalf("Class = %v, want Transient", providerErr.Class)
			}
			if len(providerErr.Message) > maxErrorMessage {
				t.Fatalf("Message length = %d, want at most %d", len(providerErr.Message), maxErrorMessage)
			}
		})
	}
}

func TestSendInvalidMessage(t *testing.T) {
	var called atomic.Bool
	transport := roundTripFunc(func(*http.Request) (*http.Response, error) {
		called.Store(true)
		return nil, errors.New("unexpected request")
	})
	sender := newTestSender(t, Config{Timeout: time.Second, Transport: transport})

	tests := []struct {
		name   string
		mutate func(*WebhookMessage)
	}{
		{name: "empty URL", mutate: func(m *WebhookMessage) { m.URL = "" }},
		{name: "bad scheme", mutate: func(m *WebhookMessage) { m.URL = "ftp://example.com/hook" }},
		{name: "missing host", mutate: func(m *WebhookMessage) { m.URL = "http:///hook" }},
		{name: "malformed URL", mutate: func(m *WebhookMessage) { m.URL = "://bad" }},
		{name: "userinfo", mutate: func(m *WebhookMessage) { m.URL = "https://user@example.com/hook" }},
		{name: "nil secret", mutate: func(m *WebhookMessage) { m.Secret = nil }},
		{name: "empty secret", mutate: func(m *WebhookMessage) { m.Secret = []byte{} }},
		{name: "nil message ID", mutate: func(m *WebhookMessage) { m.MessageID = uuid.Nil }},
		{name: "nil body", mutate: func(m *WebhookMessage) { m.Body = nil }},
		{name: "empty body", mutate: func(m *WebhookMessage) { m.Body = []byte{} }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			message := testMessage("http://example.com/hook")
			tt.mutate(&message)
			result, err := sender.Send(context.Background(), message)
			if called.Load() {
				t.Fatal("transport was called for invalid message")
			}
			if result.ProviderStatus != 0 {
				t.Fatalf("ProviderStatus = %d, want 0", result.ProviderStatus)
			}
			if result.Duration < 0 {
				t.Fatalf("Duration = %v, want non-negative", result.Duration)
			}
			providerErr := requireProviderError(t, err)
			if providerErr.Class != Permanent {
				t.Fatalf("Class = %v, want Permanent", providerErr.Class)
			}
			if providerErr.StatusCode != 0 {
				t.Fatalf("StatusCode = %d, want 0", providerErr.StatusCode)
			}
			if !errors.Is(err, ErrInvalidMessage) {
				t.Fatalf("Send() error = %v, want ErrInvalidMessage", err)
			}
		})
	}
}

func TestSendBlockedAddressDefault(t *testing.T) {
	targets := []string{
		"http://127.0.0.1/hook",
		"http://10.1.2.3/hook",
		"http://169.254.169.254/latest/meta-data",
		"https://[::1]/hook",
	}

	for _, target := range targets {
		t.Run(target, func(t *testing.T) {
			sender, err := NewSender(Config{Timeout: time.Second})
			if err != nil {
				t.Fatalf("NewSender() error = %v", err)
			}

			result, err := sender.Send(context.Background(), testMessage(target))
			if result.ProviderStatus != 0 {
				t.Fatalf("ProviderStatus = %d, want 0", result.ProviderStatus)
			}
			providerErr := requireProviderError(t, err)
			if providerErr.Class != Permanent {
				t.Fatalf("Class = %v, want Permanent", providerErr.Class)
			}
			if !errors.Is(err, webhookguard.ErrBlockedAddress) {
				t.Fatalf("Send() error = %v, want %v", err, webhookguard.ErrBlockedAddress)
			}
		})
	}
}

func TestSendBlockedAddressAllowPrivate(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	sender, err := NewSender(Config{Timeout: time.Second, AllowPrivate: true})
	if err != nil {
		t.Fatalf("NewSender() error = %v", err)
	}

	result, err := sender.Send(context.Background(), testMessage(server.URL))
	if err != nil {
		t.Fatalf("Send() error = %v", err)
	}
	if result.ProviderStatus != http.StatusOK {
		t.Fatalf("ProviderStatus = %d, want %d", result.ProviderStatus, http.StatusOK)
	}
}

func TestSendCustomTransportValidatesURL(t *testing.T) {
	var called atomic.Bool
	transport := roundTripFunc(func(*http.Request) (*http.Response, error) {
		called.Store(true)
		return nil, errors.New("unexpected request")
	})
	sender, err := NewSender(Config{Timeout: time.Second, Transport: transport})
	if err != nil {
		t.Fatalf("NewSender() error = %v", err)
	}
	if _, ok := sender.client.Transport.(roundTripFunc); !ok {
		t.Fatal("custom transport was not preserved")
	}

	_, err = sender.Send(context.Background(), testMessage("http://127.0.0.1/hook"))
	if !errors.Is(err, webhookguard.ErrBlockedAddress) {
		t.Fatalf("Send() error = %v, want %v", err, webhookguard.ErrBlockedAddress)
	}
	if called.Load() {
		t.Fatal("transport was called for blocked URL")
	}
}

func TestSendErrorLogsRedacted(t *testing.T) {
	var signatureMu sync.Mutex
	var signature string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		signatureMu.Lock()
		signature = r.Header.Get(HeaderSignature)
		signatureMu.Unlock()
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, "upstream unavailable")
	}))
	defer server.Close()

	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	sender := newTestSender(t, Config{
		Timeout: time.Second,
		Logger:  logger,
	})

	message := testMessage(server.URL)
	_, err := sender.Send(context.Background(), message)
	providerErr := requireProviderError(t, err)
	if providerErr.Class != Transient {
		t.Fatalf("Class = %v, want Transient", providerErr.Class)
	}

	records := deliveryLogRecords(t, logs.String())
	if len(records) != 1 {
		t.Fatalf("log records = %d, want 1:\n%s", len(records), logs.String())
	}
	record := records[0]
	if record["provider_status"] != float64(http.StatusServiceUnavailable) {
		t.Fatalf("log provider_status = %v", record["provider_status"])
	}
	if record["class"] != "transient" {
		t.Fatalf("log class = %v", record["class"])
	}
	if record["error"] == "" {
		t.Fatal("log error is empty")
	}
	signatureMu.Lock()
	gotSignature := signature
	signatureMu.Unlock()
	assertLogsSafe(t, logs.String(), message, gotSignature)
}

func TestNewSenderConfig(t *testing.T) {
	sender, err := NewSender(Config{})
	if err != nil {
		t.Fatalf("NewSender() error = %v", err)
	}
	if sender.client.Timeout != DefaultTimeout {
		t.Fatalf("Timeout = %v, want %v", sender.client.Timeout, DefaultTimeout)
	}
	if sender.logger == nil {
		t.Fatal("logger is nil")
	}
	if sender.now == nil {
		t.Fatal("now is nil")
	}
	if sender.guard == nil {
		t.Fatal("guard is nil")
	}
	if sender.client.Transport == nil {
		t.Fatal("default transport is nil")
	}

	if _, err := NewSender(Config{Timeout: -time.Second}); err == nil {
		t.Fatal("NewSender() with negative timeout error = nil")
	}
}

func installWebhookSpanRecorder(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()

	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)

	t.Cleanup(func() {
		otel.SetTracerProvider(previous)
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Errorf("shutdown tracer provider: %v", err)
		}
	})

	return recorder
}

func onlyWebhookSpan(t *testing.T, recorder *tracetest.SpanRecorder) sdktrace.ReadOnlySpan {
	t.Helper()

	spans := recorder.Ended()
	if len(spans) != 1 {
		t.Fatalf("ended spans = %d, want 1", len(spans))
	}
	return spans[0]
}

func webhookSpanAttributesByKey(span sdktrace.ReadOnlySpan) map[attribute.Key]attribute.Value {
	attrs := make(map[attribute.Key]attribute.Value, len(span.Attributes()))
	for _, attr := range span.Attributes() {
		attrs[attr.Key] = attr.Value
	}
	return attrs
}

func assertWebhookSpanTextSafe(t *testing.T, span sdktrace.ReadOnlySpan, values ...string) {
	t.Helper()

	var texts []string
	for _, attr := range span.Attributes() {
		texts = append(texts, string(attr.Key), attr.Value.String())
	}
	for _, event := range span.Events() {
		texts = append(texts, event.Name)
		for _, attr := range event.Attributes {
			texts = append(texts, string(attr.Key), attr.Value.String())
		}
	}

	text := strings.Join(texts, "\n")
	for _, value := range values {
		if value == "" {
			continue
		}
		if strings.Contains(text, value) {
			t.Errorf("span contains sensitive value %q: %s", value, text)
		}
	}
}

func testSpanPort(t *testing.T, target string) int64 {
	t.Helper()

	parsed, err := url.Parse(target)
	if err != nil {
		t.Fatalf("parse URL: %v", err)
	}
	port, err := strconv.Atoi(parsed.Port())
	if err != nil {
		t.Fatalf("parse URL port: %v", err)
	}
	return int64(port)
}

func TestSendSpanSuccess(t *testing.T) {
	const (
		pathMarker  = "/span-path-marker"
		queryMarker = "secret-query-marker"
	)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	recorder := installWebhookSpanRecorder(t)
	sender := newTestSender(t, Config{Timeout: time.Second})
	message := testMessage(server.URL + pathMarker + "?token=" + queryMarker)

	result, err := sender.Send(context.Background(), message)
	if err != nil {
		t.Fatalf("Send() error = %v", err)
	}
	if result.ProviderStatus != http.StatusOK {
		t.Fatalf("ProviderStatus = %d, want %d", result.ProviderStatus, http.StatusOK)
	}

	span := onlyWebhookSpan(t, recorder)
	if span.Name() != "provider.webhook" {
		t.Errorf("span name = %q, want provider.webhook", span.Name())
	}
	if span.SpanKind() != trace.SpanKindClient {
		t.Errorf("span kind = %v, want client", span.SpanKind())
	}
	if span.Status().Code == codes.Error {
		t.Errorf("span status = %v, want non-error", span.Status())
	}

	attrs := webhookSpanAttributesByKey(span)
	if got := attrs["server.address"].AsString(); got != "127.0.0.1" {
		t.Errorf("server.address = %q, want 127.0.0.1", got)
	}
	if got := attrs["server.port"].AsInt64(); got != testSpanPort(t, server.URL) {
		t.Errorf("server.port = %d, want %d", got, testSpanPort(t, server.URL))
	}
	if got := attrs["http.request.method"].AsString(); got != http.MethodPost {
		t.Errorf("http.request.method = %q, want POST", got)
	}
	if got := attrs["http.response.status_code"].AsInt64(); got != http.StatusOK {
		t.Errorf("http.response.status_code = %d, want %d", got, http.StatusOK)
	}
	assertWebhookSpanTextSafe(t, span, pathMarker, queryMarker, string(message.Secret), "body-marker-7f3c")
}

func TestSendSpanHTTPError(t *testing.T) {
	const (
		pathMarker = "/span-error-path"
		bodyMarker = "upstream-body-marker"
	)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, bodyMarker)
	}))
	defer server.Close()

	recorder := installWebhookSpanRecorder(t)
	sender := newTestSender(t, Config{Timeout: time.Second})
	message := testMessage(server.URL + pathMarker)

	result, err := sender.Send(context.Background(), message)
	if err == nil {
		t.Fatal("Send() error = nil, want error")
	}
	if result.ProviderStatus != http.StatusInternalServerError {
		t.Fatalf("ProviderStatus = %d, want %d", result.ProviderStatus, http.StatusInternalServerError)
	}

	span := onlyWebhookSpan(t, recorder)
	if span.Name() != "provider.webhook" {
		t.Errorf("span name = %q, want provider.webhook", span.Name())
	}
	if span.Status().Code != codes.Error {
		t.Errorf("span status = %v, want error", span.Status())
	}
	if !strings.Contains(span.Status().Description, "transient") {
		t.Errorf("span status description = %q, want class", span.Status().Description)
	}
	if !strings.Contains(span.Status().Description, "500") {
		t.Errorf("span status description = %q, want status", span.Status().Description)
	}
	if len(span.Events()) == 0 {
		t.Error("span has no recorded error event")
	}

	attrs := webhookSpanAttributesByKey(span)
	if got := attrs["http.response.status_code"].AsInt64(); got != http.StatusInternalServerError {
		t.Errorf("http.response.status_code = %d, want 500", got)
	}
	assertWebhookSpanTextSafe(t, span, pathMarker, bodyMarker, string(message.Secret), "body-marker-7f3c")
}

func TestSendSpanSafeValidationErrors(t *testing.T) {
	const (
		pathMarker  = "/validation-path-marker"
		queryMarker = "validation-query-marker"
	)

	t.Run("blocked", func(t *testing.T) {
		recorder := installWebhookSpanRecorder(t)
		sender, err := NewSender(Config{Timeout: time.Second})
		if err != nil {
			t.Fatalf("NewSender() error = %v", err)
		}
		message := testMessage("http://127.0.0.1" + pathMarker + "?token=" + queryMarker)

		if _, err := sender.Send(context.Background(), message); err == nil {
			t.Fatal("Send() error = nil, want blocked address error")
		}

		span := onlyWebhookSpan(t, recorder)
		if span.Status().Code != codes.Error {
			t.Errorf("span status = %v, want error", span.Status())
		}
		if !strings.Contains(span.Status().Description, "permanent") {
			t.Errorf("span status description = %q, want class", span.Status().Description)
		}
		attrs := webhookSpanAttributesByKey(span)
		if _, ok := attrs["http.response.status_code"]; ok {
			t.Error("blocked span has response status attribute")
		}
		assertWebhookSpanTextSafe(t, span, pathMarker, queryMarker, string(message.Secret), "body-marker-7f3c")
	})

	t.Run("invalid", func(t *testing.T) {
		recorder := installWebhookSpanRecorder(t)
		sender := newTestSender(t, Config{Timeout: time.Second})
		message := testMessage("ftp://example.com" + pathMarker + "?token=" + queryMarker)

		if _, err := sender.Send(context.Background(), message); err == nil {
			t.Fatal("Send() error = nil, want invalid message error")
		}

		span := onlyWebhookSpan(t, recorder)
		if span.Status().Code != codes.Error {
			t.Errorf("span status = %v, want error", span.Status())
		}
		attrs := webhookSpanAttributesByKey(span)
		if _, ok := attrs["http.response.status_code"]; ok {
			t.Error("invalid span has response status attribute")
		}
		assertWebhookSpanTextSafe(t, span, pathMarker, queryMarker, string(message.Secret), "body-marker-7f3c")
	})
}
