package api

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	notifyv1 "github.com/vovkqw/notifyhub/gen/notify/v1"
	"github.com/vovkqw/notifyhub/internal/config"
	"github.com/vovkqw/notifyhub/internal/observability"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

const (
	testAPIKey  = "test-api-key-0123456789"
	testTimeout = 5 * time.Second
)

type testEnv struct {
	srv  *Server
	conn *grpc.ClientConn
	logs *bytes.Buffer
}

func testConfig() config.Config {
	return config.Config{
		APIKey: testAPIKey,
		AppEnv: "prod",
	}
}

func newTestEnv(t *testing.T, cfg config.Config) *testEnv {
	t.Helper()
	if cfg.AppEnv == "" {
		cfg.AppEnv = "prod"
	}

	logs := new(bytes.Buffer)
	logger := observability.NewWithWriter(logs, "debug", "notifyhub-api-test", "test", false)
	srv, err := NewServer(cfg, logger)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	lis := bufconn.Listen(maxRecvMsgSize)
	go func() {
		_ = srv.GRPC.Serve(lis)
	}()
	t.Cleanup(func() {
		srv.GRPC.Stop()
		_ = lis.Close()
	})

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
	})

	return &testEnv{srv: srv, conn: conn, logs: logs}
}

func testContext(t *testing.T, apiKey string, extra ...string) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	t.Cleanup(cancel)
	if apiKey != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, apiKeyMetadataKey, apiKey)
	}
	if len(extra) > 0 {
		ctx = metadata.AppendToOutgoingContext(ctx, extra...)
	}
	return ctx
}

func validEmailRequest() *notifyv1.CreateNotificationRequest {
	return &notifyv1.CreateNotificationRequest{
		IdempotencyKey: "idem-key-123",
		Target: &notifyv1.CreateNotificationRequest_Email{
			Email: &notifyv1.EmailTarget{Address: "user@example.com"},
		},
	}
}

func requireStatus(t *testing.T, err error, wantCode codes.Code, wantReason string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected %s status, got nil error", wantCode)
	}
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("error %v is not a gRPC status", err)
	}
	if st.Code() != wantCode {
		t.Fatalf("code = %s, want %s (message %q)", st.Code(), wantCode, st.Message())
	}
	if wantReason == "" {
		return
	}
	for _, detail := range st.Details() {
		info, ok := detail.(*errdetails.ErrorInfo)
		if !ok {
			continue
		}
		if info.GetReason() != wantReason {
			t.Fatalf("ErrorInfo.Reason = %q, want %q", info.GetReason(), wantReason)
		}
		if info.GetDomain() != "notifyhub" {
			t.Fatalf("ErrorInfo.Domain = %q, want %q", info.GetDomain(), "notifyhub")
		}
		return
	}
	t.Fatalf("status %v has no ErrorInfo detail", st)
}

func TestHealthCheckDoesNotRequireAPIKey(t *testing.T) {
	env := newTestEnv(t, testConfig())

	resp, err := healthpb.NewHealthClient(env.conn).Check(
		testContext(t, ""),
		&healthpb.HealthCheckRequest{},
	)
	if err != nil {
		t.Fatalf("health check: %v", err)
	}
	if resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("health status = %s, want SERVING", resp.GetStatus())
	}
}

func TestCreateNotificationRejectsMissingAndWrongAPIKey(t *testing.T) {
	env := newTestEnv(t, testConfig())
	client := notifyv1.NewNotificationServiceClient(env.conn)

	t.Run("missing key", func(t *testing.T) {
		_, err := client.CreateNotification(testContext(t, ""), validEmailRequest())
		requireStatus(t, err, codes.Unauthenticated, "UNAUTHENTICATED")
	})

	t.Run("wrong key", func(t *testing.T) {
		_, err := client.CreateNotification(testContext(t, "wrong-api-key"), validEmailRequest())
		requireStatus(t, err, codes.Unauthenticated, "UNAUTHENTICATED")
	})
}

func TestCreateNotificationRejectsWhenAPIKeyNotConfigured(t *testing.T) {
	env := newTestEnv(t, config.Config{AppEnv: "prod"})
	client := notifyv1.NewNotificationServiceClient(env.conn)

	_, err := client.CreateNotification(testContext(t, ""), validEmailRequest())
	requireStatus(t, err, codes.Unauthenticated, "UNAUTHENTICATED")
}

func TestValidationRejectsInvalidCreateNotificationRequests(t *testing.T) {
	env := newTestEnv(t, testConfig())
	client := notifyv1.NewNotificationServiceClient(env.conn)

	tests := []struct {
		name string
		req  *notifyv1.CreateNotificationRequest
	}{
		{
			name: "invalid email",
			req: &notifyv1.CreateNotificationRequest{
				IdempotencyKey: "idem-key-123",
				Target: &notifyv1.CreateNotificationRequest_Email{
					Email: &notifyv1.EmailTarget{Address: "not-an-email"},
				},
			},
		},
		{
			name: "invalid webhook endpoint UUID",
			req: &notifyv1.CreateNotificationRequest{
				IdempotencyKey: "idem-key-123",
				Target: &notifyv1.CreateNotificationRequest_WebhookEndpointId{
					WebhookEndpointId: "not-a-uuid",
				},
			},
		},
		{
			name: "missing target oneof",
			req: &notifyv1.CreateNotificationRequest{
				IdempotencyKey: "idem-key-123",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := client.CreateNotification(testContext(t, testAPIKey), tt.req)
			requireStatus(t, err, codes.InvalidArgument, "INVALID_ARGUMENT")
		})
	}
}

func TestValidCreateNotificationReachesUnimplementedHandler(t *testing.T) {
	env := newTestEnv(t, testConfig())
	client := notifyv1.NewNotificationServiceClient(env.conn)

	_, err := client.CreateNotification(testContext(t, testAPIKey), validEmailRequest())
	requireStatus(t, err, codes.Unimplemented, "")
}

func TestIdempotencyHeaderMerging(t *testing.T) {
	env := newTestEnv(t, testConfig())
	client := notifyv1.NewNotificationServiceClient(env.conn)

	t.Run("header only reaches handler", func(t *testing.T) {
		req := validEmailRequest()
		req.IdempotencyKey = ""
		ctx := testContext(t, testAPIKey, idempotencyMetadataKey, "header-idem-key")

		_, err := client.CreateNotification(ctx, req)
		requireStatus(t, err, codes.Unimplemented, "")
	})

	t.Run("matching values reach handler", func(t *testing.T) {
		req := validEmailRequest()
		ctx := testContext(t, testAPIKey, idempotencyMetadataKey, req.GetIdempotencyKey())

		_, err := client.CreateNotification(ctx, req)
		requireStatus(t, err, codes.Unimplemented, "")
	})

	t.Run("differing values rejected", func(t *testing.T) {
		req := validEmailRequest()
		ctx := testContext(t, testAPIKey, idempotencyMetadataKey, "different-idem-key")

		_, err := client.CreateNotification(ctx, req)
		requireStatus(t, err, codes.InvalidArgument, "INVALID_ARGUMENT")
	})

	t.Run("short header fails validation after merge", func(t *testing.T) {
		req := validEmailRequest()
		req.IdempotencyKey = ""
		ctx := testContext(t, testAPIKey, idempotencyMetadataKey, "short")

		_, err := client.CreateNotification(ctx, req)
		requireStatus(t, err, codes.InvalidArgument, "INVALID_ARGUMENT")
	})
}

func TestReflectionRegistration(t *testing.T) {
	tests := []struct {
		name       string
		appEnv     string
		reflection bool
		want       bool
	}{
		{name: "dev with reflection", appEnv: "dev", reflection: true, want: true},
		{name: "dev without reflection", appEnv: "dev", reflection: false, want: false},
		{name: "prod with reflection flag", appEnv: "prod", reflection: true, want: false},
		{name: "staging with reflection flag", appEnv: "staging", reflection: true, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := testConfig()
			cfg.AppEnv = tt.appEnv
			cfg.GRPCReflection = tt.reflection

			srv, err := NewServer(cfg, slog.New(slog.DiscardHandler))
			if err != nil {
				t.Fatalf("NewServer: %v", err)
			}
			t.Cleanup(srv.GRPC.Stop)

			info := srv.GRPC.GetServiceInfo()
			_, hasV1 := info["grpc.reflection.v1.ServerReflection"]
			_, hasV1Alpha := info["grpc.reflection.v1alpha.ServerReflection"]
			if hasV1 != tt.want || hasV1Alpha != tt.want {
				t.Fatalf(
					"reflection registered = (v1 %t, v1alpha %t), want both %t",
					hasV1, hasV1Alpha, tt.want,
				)
			}
		})
	}
}

func TestLoggingAndRequestID(t *testing.T) {
	env := newTestEnv(t, testConfig())
	const suppliedRequestID = "request-id-from-client"

	var header metadata.MD
	ctx := testContext(t, testAPIKey, requestIDMetadataKey, suppliedRequestID)
	_, err := healthpb.NewHealthClient(env.conn).Check(
		ctx,
		&healthpb.HealthCheckRequest{},
		grpc.Header(&header),
	)
	if err != nil {
		t.Fatalf("health check: %v", err)
	}

	headerIDs := header.Get(requestIDMetadataKey)
	if len(headerIDs) != 1 || headerIDs[0] != suppliedRequestID {
		t.Fatalf("response x-request-id = %v, want [%s]", headerIDs, suppliedRequestID)
	}

	entry := findLogEntry(t, env.logs, "/grpc.health.v1.Health/Check")
	for _, field := range []string{"grpc.method", "duration_ms", "code", "request_id"} {
		if _, ok := entry[field]; !ok {
			t.Fatalf("log entry missing %q: %v", field, entry)
		}
	}
	if entry["code"] != codes.OK.String() {
		t.Fatalf("log code = %v, want %s", entry["code"], codes.OK)
	}
	if entry["request_id"] != suppliedRequestID {
		t.Fatalf("log request_id = %v, want %s", entry["request_id"], suppliedRequestID)
	}
	if duration, ok := entry["duration_ms"].(float64); !ok || duration < 0 {
		t.Fatalf("log duration_ms = %v, want non-negative number", entry["duration_ms"])
	}
}

func TestRequestIDGeneratedWhenMissing(t *testing.T) {
	env := newTestEnv(t, testConfig())

	var header metadata.MD
	_, err := healthpb.NewHealthClient(env.conn).Check(
		testContext(t, ""),
		&healthpb.HealthCheckRequest{},
		grpc.Header(&header),
	)
	if err != nil {
		t.Fatalf("health check: %v", err)
	}

	headerIDs := header.Get(requestIDMetadataKey)
	if len(headerIDs) != 1 {
		t.Fatalf("response x-request-id = %v, want exactly one value", headerIDs)
	}
	if _, err := uuid.Parse(headerIDs[0]); err != nil {
		t.Fatalf("generated x-request-id %q is not a UUID: %v", headerIDs[0], err)
	}
}

func findLogEntry(t *testing.T, logs *bytes.Buffer, method string) map[string]any {
	t.Helper()
	for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		if line == "" {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("decode log line %q: %v", line, err)
		}
		if entry["grpc.method"] == method {
			return entry
		}
	}
	t.Fatalf("no log entry for %s in %q", method, logs.String())
	return nil
}
