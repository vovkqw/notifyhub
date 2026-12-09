package api

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	notifyv1 "github.com/vovkqw/notifyhub/gen/notify/v1"
	"github.com/vovkqw/notifyhub/internal/notification"
	"github.com/vovkqw/notifyhub/internal/observability"
	"github.com/vovkqw/notifyhub/internal/secretbox"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/encoding/protojson"
)

type fakeWebhookEndpointRepository struct {
	createFunc  func(context.Context, notification.WebhookEndpoint, []byte, []byte, int) (notification.WebhookEndpoint, error)
	listFunc    func(context.Context) ([]notification.WebhookEndpoint, error)
	disableFunc func(context.Context, uuid.UUID) (notification.WebhookEndpoint, error)
}

func (f *fakeWebhookEndpointRepository) Create(
	ctx context.Context,
	endpoint notification.WebhookEndpoint,
	nonce, ciphertext []byte,
	limit int,
) (notification.WebhookEndpoint, error) {
	if f.createFunc != nil {
		return f.createFunc(ctx, endpoint, nonce, ciphertext, limit)
	}
	return endpoint, nil
}

func (f *fakeWebhookEndpointRepository) List(
	ctx context.Context,
) ([]notification.WebhookEndpoint, error) {
	if f.listFunc != nil {
		return f.listFunc(ctx)
	}
	return nil, nil
}

func (f *fakeWebhookEndpointRepository) Disable(
	ctx context.Context,
	id uuid.UUID,
) (notification.WebhookEndpoint, error) {
	if f.disableFunc != nil {
		return f.disableFunc(ctx, id)
	}
	return notification.WebhookEndpoint{}, nil
}

func webhookEndpointTestKey() []byte {
	return bytes.Repeat([]byte{0x5a}, secretbox.KeySize)
}

func newWebhookEndpointTestHandler(
	t *testing.T,
	repo notification.WebhookEndpointRepository,
) *webhookEndpointHandler {
	t.Helper()

	service, err := notification.NewWebhookEndpointService(repo, webhookEndpointTestKey())
	if err != nil {
		t.Fatalf("NewWebhookEndpointService() error = %v", err)
	}

	return newWebhookEndpointHandler(service)
}

func TestWebhookEndpointHandlerCreate(t *testing.T) {
	key := webhookEndpointTestKey()
	createdAt := time.Date(2026, time.December, 9, 12, 30, 0, 0, time.UTC)
	updatedAt := createdAt.Add(time.Second)

	var (
		gotEndpoint   notification.WebhookEndpoint
		gotNonce      []byte
		gotCiphertext []byte
		gotLimit      int
	)
	repo := &fakeWebhookEndpointRepository{
		createFunc: func(
			_ context.Context,
			endpoint notification.WebhookEndpoint,
			nonce, ciphertext []byte,
			limit int,
		) (notification.WebhookEndpoint, error) {
			gotEndpoint = endpoint
			gotNonce = bytes.Clone(nonce)
			gotCiphertext = bytes.Clone(ciphertext)
			gotLimit = limit

			endpoint.Enabled = true
			endpoint.CreatedAt = createdAt
			endpoint.UpdatedAt = updatedAt
			return endpoint, nil
		},
	}
	handler := newWebhookEndpointTestHandler(t, repo)

	resp, err := handler.CreateWebhookEndpoint(
		context.Background(),
		&notifyv1.CreateWebhookEndpointRequest{Url: " HTTPS://Example.COM/hooks/notify#fragment "},
	)
	if err != nil {
		t.Fatalf("CreateWebhookEndpoint() error = %v", err)
	}

	if resp.GetSecret() == "" {
		t.Fatal("CreateWebhookEndpoint() secret is empty")
	}

	message := resp.GetEndpoint()
	if message == nil {
		t.Fatal("CreateWebhookEndpoint() endpoint is nil")
	}
	if gotEndpoint.ID == uuid.Nil {
		t.Fatal("repository received nil endpoint ID")
	}
	if message.GetId() != gotEndpoint.ID.String() {
		t.Errorf("endpoint id = %q, want %q", message.GetId(), gotEndpoint.ID)
	}
	if want := "https://example.com/hooks/notify"; message.GetUrl() != want {
		t.Errorf("endpoint url = %q, want %q", message.GetUrl(), want)
	}
	if message.GetUrl() != gotEndpoint.URL {
		t.Errorf("repository url = %q, response url = %q", gotEndpoint.URL, message.GetUrl())
	}
	if !message.GetEnabled() {
		t.Error("endpoint enabled = false, want true")
	}
	if message.GetCreatedAt() == nil || !message.GetCreatedAt().AsTime().Equal(createdAt) {
		t.Errorf("endpoint created_at = %v, want %s", message.GetCreatedAt(), createdAt)
	}
	if message.GetUpdatedAt() == nil || !message.GetUpdatedAt().AsTime().Equal(updatedAt) {
		t.Errorf("endpoint updated_at = %v, want %s", message.GetUpdatedAt(), updatedAt)
	}

	if gotLimit != 100 {
		t.Errorf("repository limit = %d, want 100", gotLimit)
	}
	if len(gotNonce) != secretbox.NonceSize {
		t.Errorf("repository nonce length = %d, want %d", len(gotNonce), secretbox.NonceSize)
	}
	if len(gotCiphertext) == 0 {
		t.Error("repository ciphertext is empty")
	}

	secret, err := base64.RawURLEncoding.DecodeString(resp.GetSecret())
	if err != nil {
		t.Fatalf("decode secret: %v", err)
	}
	if len(secret) != 32 {
		t.Fatalf("secret length = %d, want 32", len(secret))
	}

	opened, err := secretbox.Open(key, gotNonce, gotCiphertext, gotEndpoint.ID[:])
	if err != nil {
		t.Fatalf("decrypt stored secret: %v", err)
	}
	if !bytes.Equal(opened, secret) {
		t.Errorf("stored secret = %x, response secret = %x", opened, secret)
	}
}

func TestWebhookEndpointHandlerCreateInvalidURL(t *testing.T) {
	handler := newWebhookEndpointTestHandler(t, &fakeWebhookEndpointRepository{})

	tests := []struct {
		name string
		url  string
	}{
		{name: "empty", url: ""},
		{name: "short", url: "http://"},
		{name: "unsupported scheme", url: "ftp://example.com/hook"},
		{name: "userinfo", url: "https://user@example.com/hook"},
		{name: "non ascii host", url: "https://пример.example/hook"},
		{name: "too long", url: "https://example.com/" + strings.Repeat("a", 2048)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := handler.CreateWebhookEndpoint(
				context.Background(),
				&notifyv1.CreateWebhookEndpointRequest{Url: tt.url},
			)
			requireStatus(t, err, codes.InvalidArgument, reasonInvalidArgument)
		})
	}
}

func TestWebhookEndpointHandlerCreateEndpointLimit(t *testing.T) {
	repo := &fakeWebhookEndpointRepository{
		createFunc: func(
			context.Context,
			notification.WebhookEndpoint,
			[]byte,
			[]byte,
			int,
		) (notification.WebhookEndpoint, error) {
			return notification.WebhookEndpoint{}, fmt.Errorf("limit reached: %w", notification.ErrEndpointLimit)
		},
	}
	handler := newWebhookEndpointTestHandler(t, repo)

	_, err := handler.CreateWebhookEndpoint(
		context.Background(),
		&notifyv1.CreateWebhookEndpointRequest{Url: "https://example.com/hook"},
	)
	requireStatus(t, err, codes.ResourceExhausted, reasonEndpointLimit)
}

func TestWebhookEndpointHandlerList(t *testing.T) {
	createdAt := time.Date(2026, time.December, 9, 12, 30, 0, 0, time.UTC)
	updatedAt := createdAt.Add(time.Minute)
	enabledID := uuid.New()
	disabledID := uuid.New()

	repo := &fakeWebhookEndpointRepository{
		listFunc: func(context.Context) ([]notification.WebhookEndpoint, error) {
			return []notification.WebhookEndpoint{
				{
					ID:               enabledID,
					URL:              "https://example.com/hooks/enabled",
					SecretNonce:      []byte("enabled-nonce"),
					SecretCiphertext: []byte("enabled-ciphertext"),
					Enabled:          true,
					CreatedAt:        createdAt,
					UpdatedAt:        updatedAt,
				},
				{
					ID:               disabledID,
					URL:              "https://example.com/hooks/disabled",
					SecretNonce:      []byte("disabled-nonce"),
					SecretCiphertext: []byte("disabled-ciphertext"),
					Enabled:          false,
					CreatedAt:        createdAt,
					UpdatedAt:        updatedAt,
				},
			}, nil
		},
	}
	handler := newWebhookEndpointTestHandler(t, repo)

	resp, err := handler.ListWebhookEndpoints(
		context.Background(),
		&notifyv1.ListWebhookEndpointsRequest{},
	)
	if err != nil {
		t.Fatalf("ListWebhookEndpoints() error = %v", err)
	}
	if len(resp.GetEndpoints()) != 2 {
		t.Fatalf("endpoints length = %d, want 2", len(resp.GetEndpoints()))
	}

	enabled := resp.GetEndpoints()[0]
	if enabled.GetId() != enabledID.String() {
		t.Errorf("enabled id = %q, want %q", enabled.GetId(), enabledID)
	}
	if enabled.GetUrl() != "https://example.com/hooks/enabled" {
		t.Errorf("enabled url = %q", enabled.GetUrl())
	}
	if !enabled.GetEnabled() {
		t.Error("enabled flag = false, want true")
	}
	if enabled.GetCreatedAt() == nil || !enabled.GetCreatedAt().AsTime().Equal(createdAt) {
		t.Errorf("enabled created_at = %v, want %s", enabled.GetCreatedAt(), createdAt)
	}

	disabled := resp.GetEndpoints()[1]
	if disabled.GetId() != disabledID.String() {
		t.Errorf("disabled id = %q, want %q", disabled.GetId(), disabledID)
	}
	if disabled.GetEnabled() {
		t.Error("disabled flag = true, want false")
	}

	raw, err := protojson.Marshal(resp)
	if err != nil {
		t.Fatalf("marshal list response: %v", err)
	}
	jsonBody := strings.ToLower(string(raw))
	for _, forbidden := range []string{"secret", "nonce", "ciphertext"} {
		if strings.Contains(jsonBody, forbidden) {
			t.Errorf("list response contains %q: %s", forbidden, raw)
		}
	}
}

func TestWebhookEndpointHandlerDisable(t *testing.T) {
	id := uuid.New()

	t.Run("invalid id", func(t *testing.T) {
		handler := newWebhookEndpointTestHandler(t, &fakeWebhookEndpointRepository{})

		for _, value := range []string{"", "not-a-uuid"} {
			_, err := handler.DisableWebhookEndpoint(
				context.Background(),
				&notifyv1.DisableWebhookEndpointRequest{Id: value},
			)
			requireStatus(t, err, codes.InvalidArgument, reasonInvalidArgument)
		}
	})

	t.Run("not found", func(t *testing.T) {
		repo := &fakeWebhookEndpointRepository{
			disableFunc: func(_ context.Context, got uuid.UUID) (notification.WebhookEndpoint, error) {
				if got != id {
					t.Errorf("Disable() id = %s, want %s", got, id)
				}
				return notification.WebhookEndpoint{}, fmt.Errorf("disable: %w", notification.ErrNotFound)
			},
		}
		handler := newWebhookEndpointTestHandler(t, repo)

		_, err := handler.DisableWebhookEndpoint(
			context.Background(),
			&notifyv1.DisableWebhookEndpointRequest{Id: id.String()},
		)
		requireStatus(t, err, codes.NotFound, reasonNotFound)
	})

	t.Run("success", func(t *testing.T) {
		updatedAt := time.Date(2026, time.December, 9, 12, 30, 0, 0, time.UTC)
		repo := &fakeWebhookEndpointRepository{
			disableFunc: func(context.Context, uuid.UUID) (notification.WebhookEndpoint, error) {
				return notification.WebhookEndpoint{
					ID:        id,
					URL:       "https://example.com/hooks/notify",
					Enabled:   false,
					UpdatedAt: updatedAt,
				}, nil
			},
		}
		handler := newWebhookEndpointTestHandler(t, repo)

		resp, err := handler.DisableWebhookEndpoint(
			context.Background(),
			&notifyv1.DisableWebhookEndpointRequest{Id: id.String()},
		)
		if err != nil {
			t.Fatalf("DisableWebhookEndpoint() error = %v", err)
		}
		if resp.GetEndpoint().GetId() != id.String() {
			t.Errorf("endpoint id = %q, want %q", resp.GetEndpoint().GetId(), id)
		}
		if resp.GetEndpoint().GetEnabled() {
			t.Error("endpoint enabled = true, want false")
		}
		if resp.GetEndpoint().GetUpdatedAt() == nil ||
			!resp.GetEndpoint().GetUpdatedAt().AsTime().Equal(updatedAt) {
			t.Errorf("endpoint updated_at = %v, want %s", resp.GetEndpoint().GetUpdatedAt(), updatedAt)
		}
	})
}

func TestWebhookEndpointSecretNotLogged(t *testing.T) {
	const secret = "secret-value-that-must-not-be-logged"

	var logs bytes.Buffer
	logger := observability.NewWithWriter(&logs, "debug", "notifyhub-api-test", "test", false)

	handler := func(context.Context, any) (any, error) {
		return &notifyv1.CreateWebhookEndpointResponse{Secret: secret}, nil
	}

	resp, err := loggingInterceptor(logger)(
		context.Background(),
		&notifyv1.CreateWebhookEndpointRequest{Url: "https://example.com/hook"},
		&grpc.UnaryServerInfo{
			FullMethod: notifyv1.WebhookEndpointService_CreateWebhookEndpoint_FullMethodName,
		},
		handler,
	)
	if err != nil {
		t.Fatalf("loggingInterceptor() error = %v", err)
	}

	created, ok := resp.(*notifyv1.CreateWebhookEndpointResponse)
	if !ok || created.GetSecret() != secret {
		t.Fatalf("interceptor response = %T %v, want endpoint response with secret", resp, resp)
	}

	output := logs.String()
	if strings.Contains(output, secret) {
		t.Fatalf("secret leaked into logs: %s", output)
	}
	if !strings.Contains(output, "grpc request") {
		t.Errorf("request was not logged: %s", output)
	}
}

func TestWebhookEndpointStatusError(t *testing.T) {
	tests := []struct {
		name   string
		err    error
		code   codes.Code
		reason string
	}{
		{
			name:   "invalid argument",
			err:    notification.ErrInvalidArgument,
			code:   codes.InvalidArgument,
			reason: reasonInvalidArgument,
		},
		{
			name:   "not found",
			err:    notification.ErrNotFound,
			code:   codes.NotFound,
			reason: reasonNotFound,
		},
		{
			name:   "endpoint limit",
			err:    notification.ErrEndpointLimit,
			code:   codes.ResourceExhausted,
			reason: reasonEndpointLimit,
		},
		{
			name:   "conflict",
			err:    notification.ErrConflict,
			code:   codes.AlreadyExists,
			reason: reasonConflict,
		},
		{
			name:   "internal",
			err:    errors.New("unexpected failure"),
			code:   codes.Internal,
			reason: reasonInternal,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			requireStatus(t, webhookEndpointStatusError(tt.err), tt.code, tt.reason)
		})
	}
}
