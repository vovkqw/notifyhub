package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	notifyv1 "github.com/vovkqw/notifyhub/gen/notify/v1"
	"github.com/vovkqw/notifyhub/internal/observability"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestNormalizeEndpoint(t *testing.T) {
	tests := []struct {
		in   string
		want string
	}{
		{in: ":50051", want: "127.0.0.1:50051"},
		{in: "0.0.0.0:50051", want: "127.0.0.1:50051"},
		{in: "127.0.0.1:50051", want: "127.0.0.1:50051"},
		{in: "localhost:50051", want: "localhost:50051"},
		{in: "dns:///notify-api:50051", want: "dns:///notify-api:50051"},
	}

	for _, tt := range tests {
		if got := normalizeEndpoint(tt.in); got != tt.want {
			t.Errorf("normalizeEndpoint(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
}

func TestForwardResponseStatusCodes(t *testing.T) {
	env := newTestEnv(t, 1000, 1000)

	tests := []struct {
		name   string
		path   string
		body   string
		status int
	}{
		{
			name:   "create notification",
			path:   "/v1/notifications",
			body:   `{"email":{"address":"user@example.com"}}`,
			status: http.StatusAccepted,
		},
		{
			name:   "create webhook endpoint",
			path:   "/v1/webhook-endpoints",
			body:   `{"url":"https://example.com/hook"}`,
			status: http.StatusCreated,
		},
		{
			name:   "cancel notification",
			path:   "/v1/notifications/abc/cancel",
			status: http.StatusOK,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := env.request(t, http.MethodPost, tt.path, tt.body, map[string]string{
				"X-API-Key": "test-key",
			})
			if rec.Code != tt.status {
				t.Fatalf("status = %d, want %d; body = %s", rec.Code, tt.status, rec.Body.String())
			}
			if got := rec.Header().Get("Content-Type"); got != "application/json" {
				t.Errorf("Content-Type = %q, want application/json", got)
			}
		})
	}
}

func TestGRPCErrorsBecomeProblems(t *testing.T) {
	env := newTestEnv(t, 1000, 1000)

	tests := []struct {
		name       string
		address    string
		wantStatus int
		wantReason string
	}{
		{
			name:       "unauthenticated uses error info",
			address:    "unauth@example.com",
			wantStatus: http.StatusUnauthorized,
			wantReason: "API_KEY_MISSING",
		},
		{
			name:       "not found falls back to code",
			address:    "notfound@example.com",
			wantStatus: http.StatusNotFound,
			wantReason: "NOT_FOUND",
		},
		{
			name:       "conflict uses error info",
			address:    "conflict@example.com",
			wantStatus: http.StatusConflict,
			wantReason: "NOTIFICATION_ALREADY_EXISTS",
		},
		{
			name:       "failed precondition maps to 412",
			address:    "precondition@example.com",
			wantStatus: http.StatusPreconditionFailed,
			wantReason: "FAILED_PRECONDITION",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := env.request(t, http.MethodPost, "/v1/notifications",
				`{"email":{"address":"`+tt.address+`"}}`,
				map[string]string{"X-API-Key": "test-key"},
			)
			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d; body = %s", rec.Code, tt.wantStatus, rec.Body.String())
			}

			got := decodeProblem(t, rec)
			if got.Status != tt.wantStatus {
				t.Errorf("problem.status = %d, want %d", got.Status, tt.wantStatus)
			}
			if got.Reason != tt.wantReason {
				t.Errorf("problem.reason = %q, want %q", got.Reason, tt.wantReason)
			}
			wantType := problemTypeBase + strings.ToLower(tt.wantReason)
			if got.Type != wantType {
				t.Errorf("problem.type = %q, want %q", got.Type, wantType)
			}
			if got.Title == "" || got.Detail == "" {
				t.Errorf("problem title/detail must be set, got %+v", got)
			}
		})
	}
}

func TestMalformedJSONProblem(t *testing.T) {
	env := newTestEnv(t, 1000, 1000)

	rec := env.request(t, http.MethodPost, "/v1/notifications", `{"email":`,
		map[string]string{"X-API-Key": "test-key"})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d; body = %s", rec.Code, http.StatusBadRequest, rec.Body.String())
	}

	got := decodeProblem(t, rec)
	if got.Reason != "INVALID_ARGUMENT" {
		t.Errorf("problem.reason = %q, want INVALID_ARGUMENT", got.Reason)
	}
	if got.Status != http.StatusBadRequest {
		t.Errorf("problem.status = %d, want 400", got.Status)
	}

	var raw map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatalf("decode raw problem: %v", err)
	}
	wantFields := []string{"type", "title", "status", "detail", "reason", "request_id"}
	if len(raw) != len(wantFields) {
		t.Errorf("problem fields = %d, want %d (%v)", len(raw), len(wantFields), raw)
	}
	for _, field := range wantFields {
		if _, ok := raw[field]; !ok {
			t.Errorf("problem is missing field %q", field)
		}
	}
}

func TestUnknownPathAndWrongMethod(t *testing.T) {
	env := newTestEnv(t, 1000, 1000)

	t.Run("unknown path", func(t *testing.T) {
		rec := env.request(t, http.MethodGet, "/v1/does-not-exist", "",
			map[string]string{"X-API-Key": "test-key"})
		if rec.Code != http.StatusNotFound {
			t.Fatalf("status = %d, want 404; body = %s", rec.Code, rec.Body.String())
		}
		got := decodeProblem(t, rec)
		if got.Reason != "NOT_FOUND" {
			t.Errorf("problem.reason = %q, want NOT_FOUND", got.Reason)
		}
	})

	t.Run("wrong method", func(t *testing.T) {
		rec := env.request(t, http.MethodDelete, "/v1/notifications", "",
			map[string]string{"X-API-Key": "test-key"})
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("status = %d, want 405; body = %s", rec.Code, rec.Body.String())
		}
		got := decodeProblem(t, rec)
		if got.Reason != "METHOD_NOT_ALLOWED" {
			t.Errorf("problem.reason = %q, want METHOD_NOT_ALLOWED", got.Reason)
		}
	})
}

func TestRequestIDIsEchoedInHeaderAndProblem(t *testing.T) {
	env := newTestEnv(t, 1000, 1000)

	t.Run("incoming id", func(t *testing.T) {
		rec := env.request(t, http.MethodPost, "/v1/notifications", `{`,
			map[string]string{
				"X-API-Key":    "test-key",
				"X-Request-ID": "request-123",
			})
		if got := rec.Header().Get("X-Request-ID"); got != "request-123" {
			t.Errorf("X-Request-ID = %q, want request-123", got)
		}
		if got := decodeProblem(t, rec).RequestID; got != "request-123" {
			t.Errorf("problem.request_id = %q, want request-123", got)
		}
	})

	t.Run("generated id", func(t *testing.T) {
		rec := env.request(t, http.MethodPost, "/v1/notifications", `{`,
			map[string]string{"X-API-Key": "test-key"})
		headerID := rec.Header().Get("X-Request-ID")
		bodyID := decodeProblem(t, rec).RequestID
		if headerID == "" || bodyID == "" {
			t.Fatalf("request IDs must not be empty: header=%q body=%q", headerID, bodyID)
		}
		if headerID != bodyID {
			t.Errorf("header ID %q != body ID %q", headerID, bodyID)
		}
	})
}

func TestJSONProtoNamesAndEmitUnpopulated(t *testing.T) {
	env := newTestEnv(t, 1000, 1000)

	snake := env.request(t, http.MethodGet, "/v1/notifications/snake", "",
		map[string]string{"X-API-Key": "test-key"})
	if snake.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %s", snake.Code, snake.Body.String())
	}
	body := snake.Body.String()
	for _, want := range []string{`"attempt_count":2`, `"last_error":"boom"`} {
		if !strings.Contains(body, want) {
			t.Errorf("body missing %s: %s", want, body)
		}
	}
	for _, unwanted := range []string{"attemptCount", "lastError"} {
		if strings.Contains(body, unwanted) {
			t.Errorf("body contains camelCase field %s: %s", unwanted, body)
		}
	}

	zero := env.request(t, http.MethodGet, "/v1/notifications/zero", "",
		map[string]string{"X-API-Key": "test-key"})
	if zero.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %s", zero.Code, zero.Body.String())
	}
	for _, unwanted := range []string{"attempt_count", "last_error", "created_at", "delivered_at"} {
		if strings.Contains(zero.Body.String(), unwanted) {
			t.Errorf("zero-value field %s should be omitted: %s", unwanted, zero.Body.String())
		}
	}
}

func TestIncomingHeadersForwarded(t *testing.T) {
	env := newTestEnv(t, 1000, 1000)

	rec := env.request(t, http.MethodPost, "/v1/notifications",
		`{"email":{"address":"user@example.com"}}`,
		map[string]string{
			"X-API-Key":       "secret-api-key",
			"Idempotency-Key": "idem-12345678",
			"X-Request-ID":    "request-abc",
			"X-Not-Forwarded": "must-not-arrive",
		})
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202; body = %s", rec.Code, rec.Body.String())
	}

	md := env.state.lastMetadata()
	if got := md.Get("idempotency-key"); len(got) != 1 || got[0] != "idem-12345678" {
		t.Errorf("idempotency-key metadata = %v, want [idem-12345678]", got)
	}
	if got := md.Get("x-api-key"); len(got) != 1 || got[0] != "secret-api-key" {
		t.Errorf("x-api-key metadata = %v, want [secret-api-key]", got)
	}
	if got := md.Get("x-request-id"); len(got) != 1 || got[0] != "request-abc" {
		t.Errorf("x-request-id metadata = %v, want [request-abc]", got)
	}
	if got := md.Get("x-not-forwarded"); len(got) != 0 {
		t.Errorf("x-not-forwarded metadata = %v, want none", got)
	}
}

func TestRateLimit(t *testing.T) {
	env := newTestEnv(t, 1, 1)

	first := env.request(t, http.MethodGet, "/v1/notifications", "",
		map[string]string{"X-API-Key": "key-a"})
	if first.Code != http.StatusOK {
		t.Fatalf("first status = %d, want 200; body = %s", first.Code, first.Body.String())
	}

	limited := env.request(t, http.MethodGet, "/v1/notifications", "",
		map[string]string{"X-API-Key": "key-a"})
	if limited.Code != http.StatusTooManyRequests {
		t.Fatalf("second status = %d, want 429; body = %s", limited.Code, limited.Body.String())
	}
	if got := limited.Header().Get("Retry-After"); got == "" {
		t.Error("Retry-After header is missing")
	}

	got := decodeProblem(t, limited)
	if got.Reason != "RATE_LIMITED" {
		t.Errorf("problem.reason = %q, want RATE_LIMITED", got.Reason)
	}
	if got.Type != problemTypeBase+"rate_limited" {
		t.Errorf("problem.type = %q, want %srate_limited", got.Type, problemTypeBase)
	}

	otherKey := env.request(t, http.MethodGet, "/v1/notifications", "",
		map[string]string{"X-API-Key": "key-b"})
	if otherKey.Code != http.StatusOK {
		t.Errorf("different key status = %d, want 200", otherKey.Code)
	}

	emptyFirst := env.request(t, http.MethodGet, "/v1/notifications", "", nil)
	if emptyFirst.Code != http.StatusOK {
		t.Errorf("empty-key first status = %d, want 200", emptyFirst.Code)
	}
	emptySecond := env.request(t, http.MethodGet, "/v1/notifications", "", nil)
	if emptySecond.Code != http.StatusTooManyRequests {
		t.Errorf("empty-key second status = %d, want 429", emptySecond.Code)
	}

	nonAPI := env.request(t, http.MethodGet, "/not-an-api-route", "",
		map[string]string{"X-API-Key": "key-a"})
	if nonAPI.Code != http.StatusNotFound {
		t.Errorf("non-/v1/ path status = %d, want 404 (rate limiter must bypass)", nonAPI.Code)
	}
}

func TestHTTPMetricsRecordsMethodAndCode(t *testing.T) {
	env := newTestEnv(t, 1000, 1000)

	created := env.request(t, http.MethodPost, "/v1/notifications",
		`{"email":{"address":"user@example.com"}}`,
		map[string]string{"X-API-Key": "test-key"})
	if created.Code != http.StatusAccepted {
		t.Fatalf("create status = %d, want 202; body = %s", created.Code, created.Body.String())
	}

	missing := env.request(t, http.MethodGet, "/v1/does-not-exist", "",
		map[string]string{"X-API-Key": "test-key"})
	if missing.Code != http.StatusNotFound {
		t.Fatalf("missing status = %d, want 404; body = %s", missing.Code, missing.Body.String())
	}

	families := gatewayMetricFamilies(t, env.metrics.Registry())
	requests := families["notifyhub_http_requests_total"]
	if requests == nil {
		t.Fatal("notifyhub_http_requests_total not found")
	}
	assertGatewayCounter(t, requests, map[string]string{"method": "POST", "code": "202"}, 1)
	assertGatewayCounter(t, requests, map[string]string{"method": "GET", "code": "404"}, 1)

	duration := families["notifyhub_http_request_duration_seconds"]
	if duration == nil {
		t.Fatal("notifyhub_http_request_duration_seconds not found")
	}
	post := gatewayFindMetric(t, duration, map[string]string{"method": "POST"})
	if got := post.GetHistogram().GetSampleCount(); got != 1 {
		t.Errorf("POST duration sample count = %d, want 1", got)
	}
	assertGatewayLabelNames(t, requests, "code", "method")
	assertGatewayLabelNames(t, duration, "method")
}

func TestRateLimitMetrics(t *testing.T) {
	env := newTestEnv(t, 1, 1)

	first := env.request(t, http.MethodGet, "/v1/notifications", "",
		map[string]string{"X-API-Key": "key-a"})
	if first.Code != http.StatusOK {
		t.Fatalf("first status = %d, want 200; body = %s", first.Code, first.Body.String())
	}

	limited := env.request(t, http.MethodGet, "/v1/notifications", "",
		map[string]string{"X-API-Key": "key-a"})
	if limited.Code != http.StatusTooManyRequests {
		t.Fatalf("second status = %d, want 429; body = %s", limited.Code, limited.Body.String())
	}

	families := gatewayMetricFamilies(t, env.metrics.Registry())
	rateLimited := gatewayFindMetric(t, families["notifyhub_rate_limited_total"], nil)
	if got := rateLimited.GetCounter().GetValue(); got != 1 {
		t.Errorf("rate limited counter = %v, want 1", got)
	}

	requests := families["notifyhub_http_requests_total"]
	if requests == nil {
		t.Fatal("notifyhub_http_requests_total not found")
	}
	assertGatewayCounter(t, requests, map[string]string{"method": "GET", "code": "429"}, 1)
}

func TestBodyLimit(t *testing.T) {
	env := newTestEnv(t, 1000, 1000)

	req := httptest.NewRequest(http.MethodPost, "/v1/notifications", strings.NewReader(`{}`))
	req.ContentLength = maxBodyBytes + 1
	req.Header.Set("X-API-Key", "test-key")
	rec := httptest.NewRecorder()
	env.handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413; body = %s", rec.Code, rec.Body.String())
	}
	got := decodeProblem(t, rec)
	if got.Reason != "PAYLOAD_TOO_LARGE" {
		t.Errorf("problem.reason = %q, want PAYLOAD_TOO_LARGE", got.Reason)
	}
}

func TestHealthAndReadiness(t *testing.T) {
	t.Run("health", func(t *testing.T) {
		rec := httptest.NewRecorder()
		HealthHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		if got := rec.Header().Get("Content-Type"); got != "application/json" {
			t.Errorf("Content-Type = %q, want application/json", got)
		}
		if got := rec.Body.String(); got != `{"status":"ok"}` {
			t.Errorf("body = %q, want %q", got, `{"status":"ok"}`)
		}
	})

	t.Run("readiness with nil pool", func(t *testing.T) {
		rec := httptest.NewRecorder()
		ReadyHandler(nil).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))

		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503", rec.Code)
		}
		want := `{"status":"unavailable","checks":{"postgres":"down"}}`
		if got := rec.Body.String(); got != want {
			t.Errorf("body = %q, want %q", got, want)
		}
	})
}

func TestMetricsHandler(t *testing.T) {
	rec := httptest.NewRecorder()
	observability.NewMetrics().Handler().ServeHTTP(
		rec,
		httptest.NewRequest(http.MethodGet, "/metrics", nil),
	)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "go_goroutines") {
		t.Errorf("metrics body does not contain go_goroutines")
	}
}

func TestRecoveryMiddleware(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))

	handler := requestIDMiddleware(recoveryMiddleware(logger,
		http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			panic("super-secret-panic-value")
		})))

	req := httptest.NewRequest(http.MethodGet, "/v1/notifications", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500; body = %s", rec.Code, rec.Body.String())
	}
	got := decodeProblem(t, rec)
	if got.Reason != "INTERNAL" {
		t.Errorf("problem.reason = %q, want INTERNAL", got.Reason)
	}
	if strings.Contains(logs.String(), "super-secret-panic-value") {
		t.Errorf("panic value leaked into logs: %s", logs.String())
	}
	if !strings.Contains(logs.String(), `"panic_type":"string"`) {
		t.Errorf("panic type was not logged: %s", logs.String())
	}
}

func TestSingleHTTPLogPerRequest(t *testing.T) {
	env := newTestEnv(t, 1000, 1000)

	rec := env.request(t, http.MethodGet, "/v1/notifications", "",
		map[string]string{"X-API-Key": "secret-api-key"})
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}

	logs := env.logs.String()
	if count := strings.Count(logs, `"msg":"http request"`); count != 1 {
		t.Errorf("http request log lines = %d, want 1; logs = %s", count, logs)
	}
	if strings.Contains(logs, "secret-api-key") {
		t.Errorf("API key leaked into logs: %s", logs)
	}
}

func decodeProblem(t *testing.T, rec *httptest.ResponseRecorder) problem {
	t.Helper()

	if got := rec.Header().Get("Content-Type"); got != "application/problem+json" {
		t.Fatalf("Content-Type = %q, want application/problem+json; body = %s", got, rec.Body.String())
	}
	var got problem
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode problem: %v; body = %s", err, rec.Body.String())
	}
	return got
}

type testEnv struct {
	handler http.Handler
	state   *fakeState
	logs    *bytes.Buffer
	metrics *observability.Metrics
}

func newTestEnv(t *testing.T, rps float64, burst int) *testEnv {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	state := &fakeState{}
	server := grpc.NewServer()
	notifyv1.RegisterNotificationServiceServer(server, &fakeNotificationServer{state: state})
	notifyv1.RegisterWebhookEndpointServiceServer(server, &fakeWebhookEndpointServer{state: state})

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- server.Serve(listener)
	}()
	t.Cleanup(func() {
		server.Stop()
		if err := <-serveErr; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("serve fake grpc: %v", err)
		}
	})

	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	metrics := observability.NewMetrics()
	gw, err := newGateway(ctx, listener.Addr().String(), logger, rps, burst, WithMetrics(metrics))
	if err != nil {
		t.Fatalf("new gateway: %v", err)
	}
	t.Cleanup(func() {
		if err := gw.Close(); err != nil {
			t.Errorf("close gateway: %v", err)
		}
	})

	return &testEnv{handler: gw.Handler, state: state, logs: &logs, metrics: metrics}
}

func (e *testEnv) request(
	t *testing.T,
	method, path, body string,
	headers map[string]string,
) *httptest.ResponseRecorder {
	t.Helper()

	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, path, reader)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}

	rec := httptest.NewRecorder()
	e.handler.ServeHTTP(rec, req)
	return rec
}

type fakeState struct {
	mu       sync.Mutex
	metadata metadata.MD
}

func (s *fakeState) record(ctx context.Context) {
	md, _ := metadata.FromIncomingContext(ctx)

	s.mu.Lock()
	defer s.mu.Unlock()
	s.metadata = md.Copy()
}

func (s *fakeState) lastMetadata() metadata.MD {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.metadata.Copy()
}

type fakeNotificationServer struct {
	notifyv1.UnimplementedNotificationServiceServer
	state *fakeState
}

func (f *fakeNotificationServer) CreateNotification(
	ctx context.Context,
	req *notifyv1.CreateNotificationRequest,
) (*notifyv1.CreateNotificationResponse, error) {
	f.state.record(ctx)

	switch req.GetEmail().GetAddress() {
	case "unauth@example.com":
		return nil, withReason(codes.Unauthenticated, "API_KEY_MISSING")
	case "notfound@example.com":
		return nil, status.Error(codes.NotFound, "notification not found")
	case "conflict@example.com":
		return nil, withReason(codes.AlreadyExists, "NOTIFICATION_ALREADY_EXISTS")
	case "precondition@example.com":
		return nil, status.Error(codes.FailedPrecondition, "notification cannot be canceled")
	}

	return &notifyv1.CreateNotificationResponse{
		Notification: &notifyv1.Notification{
			Id:      "11111111-1111-1111-1111-111111111111",
			Channel: notifyv1.Channel_CHANNEL_EMAIL,
			Status:  notifyv1.Status_STATUS_PENDING,
		},
	}, nil
}

func (f *fakeNotificationServer) GetNotification(
	ctx context.Context,
	req *notifyv1.GetNotificationRequest,
) (*notifyv1.GetNotificationResponse, error) {
	f.state.record(ctx)

	notification := &notifyv1.Notification{
		Id:      req.GetId(),
		Channel: notifyv1.Channel_CHANNEL_EMAIL,
		Status:  notifyv1.Status_STATUS_PENDING,
	}
	if req.GetId() == "snake" {
		notification.AttemptCount = 2
		notification.LastError = "boom"
	}
	return &notifyv1.GetNotificationResponse{Notification: notification}, nil
}

func (f *fakeNotificationServer) ListNotifications(
	ctx context.Context,
	_ *notifyv1.ListNotificationsRequest,
) (*notifyv1.ListNotificationsResponse, error) {
	f.state.record(ctx)
	return &notifyv1.ListNotificationsResponse{}, nil
}

func (f *fakeNotificationServer) CancelNotification(
	ctx context.Context,
	req *notifyv1.CancelNotificationRequest,
) (*notifyv1.CancelNotificationResponse, error) {
	f.state.record(ctx)
	return &notifyv1.CancelNotificationResponse{
		Notification: &notifyv1.Notification{
			Id:      req.GetId(),
			Channel: notifyv1.Channel_CHANNEL_EMAIL,
			Status:  notifyv1.Status_STATUS_CANCELED,
		},
	}, nil
}

type fakeWebhookEndpointServer struct {
	notifyv1.UnimplementedWebhookEndpointServiceServer
	state *fakeState
}

func (f *fakeWebhookEndpointServer) CreateWebhookEndpoint(
	ctx context.Context,
	req *notifyv1.CreateWebhookEndpointRequest,
) (*notifyv1.CreateWebhookEndpointResponse, error) {
	f.state.record(ctx)
	return &notifyv1.CreateWebhookEndpointResponse{
		Endpoint: &notifyv1.WebhookEndpoint{
			Id:      "22222222-2222-2222-2222-222222222222",
			Url:     req.GetUrl(),
			Enabled: true,
		},
		Secret: "whsec_test",
	}, nil
}

func withReason(code codes.Code, reason string) error {
	st := status.New(code, "test error")
	withDetails, err := st.WithDetails(&errdetails.ErrorInfo{
		Reason: reason,
		Domain: "notifyhub",
	})
	if err != nil {
		return st.Err()
	}
	return withDetails.Err()
}

func TestRequestIDMiddlewarePropagatesGeneratedID(t *testing.T) {
	var got string
	handler := requestIDMiddleware(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("X-Request-ID")
	}))

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/v1/notifications", nil)
	handler.ServeHTTP(rec, req)

	if got == "" {
		t.Fatal("request header X-Request-ID is empty")
	}
	if responseID := rec.Header().Get("X-Request-ID"); responseID != got {
		t.Fatalf("request header %q != response header %q", got, responseID)
	}
}

func gatewayMetricFamilies(t *testing.T, registry prometheus.Gatherer) map[string]*dto.MetricFamily {
	t.Helper()

	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	result := make(map[string]*dto.MetricFamily, len(families))
	for _, family := range families {
		result[family.GetName()] = family
	}
	return result
}

func gatewayFindMetric(t *testing.T, family *dto.MetricFamily, labels map[string]string) *dto.Metric {
	t.Helper()

	if family == nil {
		t.Fatal("metric family not found")
	}
	for _, metric := range family.GetMetric() {
		if gatewayLabelsEqual(metric.GetLabel(), labels) {
			return metric
		}
	}
	t.Fatalf("metric %q with labels %v not found", family.GetName(), labels)
	return nil
}

func assertGatewayCounter(t *testing.T, family *dto.MetricFamily, labels map[string]string, want float64) {
	t.Helper()

	metric := gatewayFindMetric(t, family, labels)
	if got := metric.GetCounter().GetValue(); got != want {
		t.Errorf("metric %q%v = %v, want %v", family.GetName(), labels, got, want)
	}
}

func assertGatewayLabelNames(t *testing.T, family *dto.MetricFamily, want ...string) {
	t.Helper()

	slices.Sort(want)
	for _, metric := range family.GetMetric() {
		names := make([]string, 0, len(metric.GetLabel()))
		for _, pair := range metric.GetLabel() {
			names = append(names, pair.GetName())
		}
		slices.Sort(names)
		if !slices.Equal(names, want) {
			t.Fatalf("metric %q labels = %v, want %v", family.GetName(), names, want)
		}
	}
}

func gatewayLabelsEqual(pairs []*dto.LabelPair, want map[string]string) bool {
	if len(pairs) != len(want) {
		return false
	}
	for _, pair := range pairs {
		value, ok := want[pair.GetName()]
		if !ok || value != pair.GetValue() {
			return false
		}
	}
	return true
}
