package notification

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/vovkqw/notifyhub/internal/secretbox"
	webhookguard "github.com/vovkqw/notifyhub/internal/webhook"
)

type fakeWebhookEndpointRepository struct {
	createFunc  func(ctx context.Context, endpoint WebhookEndpoint, nonce, ciphertext []byte, limit int) (WebhookEndpoint, error)
	listFunc    func(ctx context.Context) ([]WebhookEndpoint, error)
	disableFunc func(ctx context.Context, id uuid.UUID) (WebhookEndpoint, error)

	createCalls  int
	listCalls    int
	disableCalls int
}

func (f *fakeWebhookEndpointRepository) Create(
	ctx context.Context,
	endpoint WebhookEndpoint,
	nonce, ciphertext []byte,
	limit int,
) (WebhookEndpoint, error) {
	f.createCalls++
	if f.createFunc != nil {
		return f.createFunc(ctx, endpoint, nonce, ciphertext, limit)
	}

	endpoint.SecretNonce = append([]byte(nil), nonce...)
	endpoint.SecretCiphertext = append([]byte(nil), ciphertext...)

	return endpoint, nil
}

func (f *fakeWebhookEndpointRepository) List(ctx context.Context) ([]WebhookEndpoint, error) {
	f.listCalls++
	if f.listFunc != nil {
		return f.listFunc(ctx)
	}

	return nil, nil
}

func (f *fakeWebhookEndpointRepository) Disable(ctx context.Context, id uuid.UUID) (WebhookEndpoint, error) {
	f.disableCalls++
	if f.disableFunc != nil {
		return f.disableFunc(ctx, id)
	}

	return WebhookEndpoint{}, nil
}

type failingWebhookEndpointReader struct {
	err error
}

func (r failingWebhookEndpointReader) Read([]byte) (int, error) {
	return 0, r.err
}

type webhookEndpointContextKey string

func webhookEndpointTestKey() []byte {
	return bytes.Repeat([]byte{0x2a}, secretbox.KeySize)
}

func newTestWebhookEndpointService(t *testing.T, repo WebhookEndpointRepository) *WebhookEndpointService {
	t.Helper()

	service, err := NewWebhookEndpointService(repo, webhookEndpointTestKey())
	if err != nil {
		t.Fatalf("NewWebhookEndpointService() error = %v", err)
	}

	return service
}

func TestWebhookEndpointServiceCreate(t *testing.T) {
	repo := &fakeWebhookEndpointRepository{}
	createdAt := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)

	var (
		gotEndpoint   WebhookEndpoint
		gotNonce      []byte
		gotCiphertext []byte
		gotLimit      int
	)

	repo.createFunc = func(
		_ context.Context,
		endpoint WebhookEndpoint,
		nonce, ciphertext []byte,
		limit int,
	) (WebhookEndpoint, error) {
		gotEndpoint = endpoint
		gotNonce = append([]byte(nil), nonce...)
		gotCiphertext = append([]byte(nil), ciphertext...)
		gotLimit = limit

		endpoint.CreatedAt = createdAt
		endpoint.UpdatedAt = createdAt

		return endpoint, nil
	}

	service := newTestWebhookEndpointService(t, repo)
	key := webhookEndpointTestKey()

	result, err := service.Create(context.Background(), "HTTPS://Example.COM/hooks/a?x=1#frag")
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	const normalizedURL = "https://example.com/hooks/a?x=1"
	if result.Endpoint.URL != normalizedURL {
		t.Errorf("endpoint URL = %q, want %q", result.Endpoint.URL, normalizedURL)
	}
	if result.Endpoint.ID == uuid.Nil {
		t.Error("endpoint ID is nil")
	}
	if !result.Endpoint.Enabled {
		t.Error("endpoint is disabled")
	}
	if !result.Endpoint.CreatedAt.Equal(createdAt) {
		t.Errorf("endpoint CreatedAt = %v, want %v", result.Endpoint.CreatedAt, createdAt)
	}
	if result.Secret == "" {
		t.Fatal("secret is empty")
	}
	if strings.Contains(result.Secret, "=") {
		t.Errorf("secret %q contains base64 padding", result.Secret)
	}

	decodedSecret, err := base64.RawURLEncoding.DecodeString(result.Secret)
	if err != nil {
		t.Fatalf("decode secret error = %v", err)
	}
	if len(decodedSecret) != webhookEndpointSecretSize {
		t.Errorf("secret length = %d, want %d", len(decodedSecret), webhookEndpointSecretSize)
	}

	if repo.createCalls != 1 {
		t.Errorf("repo Create calls = %d, want 1", repo.createCalls)
	}
	if gotEndpoint.ID != result.Endpoint.ID {
		t.Errorf("repo endpoint ID = %s, want %s", gotEndpoint.ID, result.Endpoint.ID)
	}
	if gotEndpoint.URL != normalizedURL {
		t.Errorf("repo endpoint URL = %q, want %q", gotEndpoint.URL, normalizedURL)
	}
	if !gotEndpoint.Enabled {
		t.Error("repo endpoint is disabled")
	}
	if gotLimit != webhookEndpointLimit {
		t.Errorf("repo limit = %d, want %d", gotLimit, webhookEndpointLimit)
	}
	if len(gotNonce) != secretbox.NonceSize {
		t.Errorf("nonce length = %d, want %d", len(gotNonce), secretbox.NonceSize)
	}
	if len(gotCiphertext) == 0 {
		t.Error("ciphertext is empty")
	}

	plaintext, err := secretbox.Open(key, gotNonce, gotCiphertext, result.Endpoint.ID[:])
	if err != nil {
		t.Fatalf("secretbox.Open() error = %v", err)
	}
	if !bytes.Equal(plaintext, decodedSecret) {
		t.Error("decrypted secret differs from decoded secret")
	}

	wrongID := uuid.New()
	if _, err := secretbox.Open(key, gotNonce, gotCiphertext, wrongID[:]); !errors.Is(err, secretbox.ErrDecrypt) {
		t.Errorf("secretbox.Open() with wrong AAD error = %v, want %v", err, secretbox.ErrDecrypt)
	}
}

func TestWebhookEndpointServiceCreateInvalidURL(t *testing.T) {
	cases := []struct {
		name string
		url  string
	}{
		{"empty", ""},
		{"too short", "http://"},
		{"too long", "https://example.com/" + strings.Repeat("a", maxWebhookEndpointURLLength)},
		{"no scheme", "example.com/hooks"},
		{"ftp scheme", "ftp://example.com/hooks"},
		{"file scheme", "file:///etc/passwd"},
		{"userinfo", "https://user:pass@example.com/hooks"},
		{"empty host", "https:///hooks"},
		{"unicode host", "https://exämple.com/hooks"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			repo := &fakeWebhookEndpointRepository{}
			service := newTestWebhookEndpointService(t, repo)

			result, err := service.Create(context.Background(), tc.url)
			if !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("Create() error = %v, want %v", err, ErrInvalidArgument)
			}
			if result.Secret != "" {
				t.Errorf("secret = %q, want empty", result.Secret)
			}
			if result.Endpoint.ID != uuid.Nil {
				t.Errorf("endpoint ID = %s, want nil", result.Endpoint.ID)
			}
			if repo.createCalls != 0 {
				t.Errorf("repo Create calls = %d, want 0", repo.createCalls)
			}
		})
	}
}

func TestWebhookEndpointServiceCreateBlockedAddress(t *testing.T) {
	targets := []string{
		"http://127.0.0.1/hooks",
		"https://[::1]/hooks",
		"http://10.1.2.3/hooks",
		"http://169.254.169.254/latest/meta-data",
	}

	for _, target := range targets {
		t.Run(target, func(t *testing.T) {
			repo := &fakeWebhookEndpointRepository{}
			service := newTestWebhookEndpointService(t, repo)

			result, err := service.Create(context.Background(), target)
			if !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("Create() error = %v, want %v", err, ErrInvalidArgument)
			}
			if !errors.Is(err, webhookguard.ErrBlockedAddress) {
				t.Fatalf("Create() error = %v, want %v", err, webhookguard.ErrBlockedAddress)
			}
			if result.Secret != "" {
				t.Errorf("secret = %q, want empty", result.Secret)
			}
			if result.Endpoint.ID != uuid.Nil {
				t.Errorf("endpoint ID = %s, want nil", result.Endpoint.ID)
			}
			if repo.createCalls != 0 {
				t.Errorf("repo Create calls = %d, want 0", repo.createCalls)
			}
		})
	}
}

func TestWebhookEndpointServiceCreateHostnameWithoutDNS(t *testing.T) {
	repo := &fakeWebhookEndpointRepository{}
	service := newTestWebhookEndpointService(t, repo)

	const target = "https://webhooks.invalid/hooks"
	result, err := service.Create(context.Background(), target)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if result.Endpoint.URL != target {
		t.Errorf("endpoint URL = %q, want %q", result.Endpoint.URL, target)
	}
	if repo.createCalls != 1 {
		t.Errorf("repo Create calls = %d, want 1", repo.createCalls)
	}
}

func TestWebhookEndpointServiceWithAllowPrivateGuard(t *testing.T) {
	repo := &fakeWebhookEndpointRepository{}
	guard := webhookguard.NewGuard(true, nil, slog.New(slog.DiscardHandler))
	service, err := NewWebhookEndpointService(
		repo,
		webhookEndpointTestKey(),
		WithWebhookGuard(guard),
	)
	if err != nil {
		t.Fatalf("NewWebhookEndpointService() error = %v", err)
	}
	if service.guard != guard {
		t.Fatal("service guard differs from option argument")
	}

	const target = "http://127.0.0.1:8081/hooks"
	result, err := service.Create(context.Background(), target)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if result.Endpoint.URL != target {
		t.Errorf("endpoint URL = %q, want %q", result.Endpoint.URL, target)
	}
	if repo.createCalls != 1 {
		t.Errorf("repo Create calls = %d, want 1", repo.createCalls)
	}
}

func TestWebhookEndpointServiceCreateRandomFailure(t *testing.T) {
	repo := &fakeWebhookEndpointRepository{}
	service := newTestWebhookEndpointService(t, repo)

	readErr := errors.New("entropy unavailable")
	service.random = failingWebhookEndpointReader{err: readErr}

	result, err := service.Create(context.Background(), "https://example.com/hooks")
	if !errors.Is(err, readErr) {
		t.Fatalf("Create() error = %v, want %v", err, readErr)
	}
	if result.Secret != "" {
		t.Errorf("secret = %q, want empty", result.Secret)
	}
	if result.Endpoint.ID != uuid.Nil {
		t.Errorf("endpoint ID = %s, want nil", result.Endpoint.ID)
	}
	if repo.createCalls != 0 {
		t.Errorf("repo Create calls = %d, want 0", repo.createCalls)
	}
}

func TestWebhookEndpointServiceCreateRepositoryError(t *testing.T) {
	repo := &fakeWebhookEndpointRepository{}
	repo.createFunc = func(
		context.Context,
		WebhookEndpoint,
		[]byte,
		[]byte,
		int,
	) (WebhookEndpoint, error) {
		return WebhookEndpoint{}, fmt.Errorf("limit reached: %w", ErrEndpointLimit)
	}

	service := newTestWebhookEndpointService(t, repo)

	result, err := service.Create(context.Background(), "https://example.com/hooks")
	if !errors.Is(err, ErrEndpointLimit) {
		t.Fatalf("Create() error = %v, want %v", err, ErrEndpointLimit)
	}
	if result.Secret != "" {
		t.Errorf("secret = %q, want empty", result.Secret)
	}
	if result.Endpoint.ID != uuid.Nil {
		t.Errorf("endpoint ID = %s, want nil", result.Endpoint.ID)
	}
	if repo.createCalls != 1 {
		t.Errorf("repo Create calls = %d, want 1", repo.createCalls)
	}
}

func TestNewWebhookEndpointService(t *testing.T) {
	key := webhookEndpointTestKey()
	repo := &fakeWebhookEndpointRepository{}

	t.Run("nil repository", func(t *testing.T) {
		service, err := NewWebhookEndpointService(nil, key)
		if err == nil {
			t.Fatal("NewWebhookEndpointService() error = nil, want error")
		}
		if service != nil {
			t.Errorf("service = %v, want nil", service)
		}
	})

	for _, size := range []int{0, 1, secretbox.KeySize - 1, secretbox.KeySize + 1, 64} {
		t.Run(fmt.Sprintf("key length %d", size), func(t *testing.T) {
			service, err := NewWebhookEndpointService(repo, make([]byte, size))
			if err == nil {
				t.Fatal("NewWebhookEndpointService() error = nil, want error")
			}
			if service != nil {
				t.Errorf("service = %v, want nil", service)
			}
		})
	}

	t.Run("valid key", func(t *testing.T) {
		service, err := NewWebhookEndpointService(repo, key)
		if err != nil {
			t.Fatalf("NewWebhookEndpointService() error = %v", err)
		}
		if service == nil {
			t.Fatal("service is nil")
		}
		if !bytes.Equal(service.key, key) {
			t.Error("service key differs from constructor argument")
		}
		if service.random != rand.Reader {
			t.Error("service random reader is not crypto/rand.Reader")
		}
		if service.guard == nil {
			t.Error("service guard is nil")
		}
	})
}

func TestNewWebhookEndpointServiceCopiesKey(t *testing.T) {
	key := webhookEndpointTestKey()
	repo := &fakeWebhookEndpointRepository{}
	service, err := NewWebhookEndpointService(repo, key)
	if err != nil {
		t.Fatalf("NewWebhookEndpointService() error = %v", err)
	}

	original := append([]byte(nil), key...)
	for i := range key {
		key[i] = 0
	}

	result, err := service.Create(context.Background(), "https://example.com/hooks")
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	decodedSecret, err := base64.RawURLEncoding.DecodeString(result.Secret)
	if err != nil {
		t.Fatalf("decode secret error = %v", err)
	}

	plaintext, err := secretbox.Open(original, result.Endpoint.SecretNonce, result.Endpoint.SecretCiphertext, result.Endpoint.ID[:])
	if err != nil {
		t.Fatalf("secretbox.Open() error = %v", err)
	}
	if !bytes.Equal(plaintext, decodedSecret) {
		t.Error("decrypted secret differs from decoded secret")
	}
}

func TestWebhookEndpointServiceList(t *testing.T) {
	repo := &fakeWebhookEndpointRepository{}
	service := newTestWebhookEndpointService(t, repo)

	ctx := context.WithValue(context.Background(), webhookEndpointContextKey("test"), "value")
	want := []WebhookEndpoint{
		{ID: uuid.New(), URL: "https://one.example/hooks", Enabled: true},
		{ID: uuid.New(), URL: "https://two.example/hooks", Enabled: false},
	}

	repo.listFunc = func(got context.Context) ([]WebhookEndpoint, error) {
		if got != ctx {
			t.Error("List() context was not passed to repository")
		}

		return want, nil
	}

	got, err := service.List(ctx)
	if err != nil {
		t.Fatalf("List() error = %v", err)
	}
	if len(got) != len(want) {
		t.Fatalf("List() returned %d endpoints, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].ID != want[i].ID || got[i].URL != want[i].URL || got[i].Enabled != want[i].Enabled {
			t.Errorf("endpoint %d = %+v, want %+v", i, got[i], want[i])
		}
	}
	if repo.listCalls != 1 {
		t.Errorf("repo List calls = %d, want 1", repo.listCalls)
	}
}

func TestWebhookEndpointServiceListError(t *testing.T) {
	repo := &fakeWebhookEndpointRepository{}
	service := newTestWebhookEndpointService(t, repo)

	listErr := errors.New("list failed")
	repo.listFunc = func(context.Context) ([]WebhookEndpoint, error) {
		return nil, listErr
	}

	got, err := service.List(context.Background())
	if !errors.Is(err, listErr) {
		t.Fatalf("List() error = %v, want %v", err, listErr)
	}
	if got != nil {
		t.Errorf("List() = %v, want nil", got)
	}
	if repo.listCalls != 1 {
		t.Errorf("repo List calls = %d, want 1", repo.listCalls)
	}
}

func TestWebhookEndpointServiceDisable(t *testing.T) {
	repo := &fakeWebhookEndpointRepository{}
	service := newTestWebhookEndpointService(t, repo)

	id := uuid.New()
	want := WebhookEndpoint{ID: id, URL: "https://example.com/hooks", Enabled: false}
	ctx := context.WithValue(context.Background(), webhookEndpointContextKey("test"), "value")

	repo.disableFunc = func(got context.Context, gotID uuid.UUID) (WebhookEndpoint, error) {
		if got != ctx {
			t.Error("Disable() context was not passed to repository")
		}
		if gotID != id {
			t.Errorf("Disable() id = %s, want %s", gotID, id)
		}

		return want, nil
	}

	got, err := service.Disable(ctx, id)
	if err != nil {
		t.Fatalf("Disable() error = %v", err)
	}
	if got.ID != want.ID || got.URL != want.URL || got.Enabled != want.Enabled {
		t.Errorf("Disable() = %+v, want %+v", got, want)
	}
	if repo.disableCalls != 1 {
		t.Errorf("repo Disable calls = %d, want 1", repo.disableCalls)
	}
}

func TestWebhookEndpointServiceDisableError(t *testing.T) {
	repo := &fakeWebhookEndpointRepository{}
	service := newTestWebhookEndpointService(t, repo)

	id := uuid.New()
	disableErr := errors.New("disable failed")
	repo.disableFunc = func(context.Context, uuid.UUID) (WebhookEndpoint, error) {
		return WebhookEndpoint{}, disableErr
	}

	got, err := service.Disable(context.Background(), id)
	if !errors.Is(err, disableErr) {
		t.Fatalf("Disable() error = %v, want %v", err, disableErr)
	}
	if got.ID != uuid.Nil {
		t.Errorf("Disable() endpoint ID = %s, want nil", got.ID)
	}
	if repo.disableCalls != 1 {
		t.Errorf("repo Disable calls = %d, want 1", repo.disableCalls)
	}
}

func TestWebhookEndpointServiceCreateGeneratesDifferentSecrets(t *testing.T) {
	repo := &fakeWebhookEndpointRepository{}
	service := newTestWebhookEndpointService(t, repo)

	first, err := service.Create(context.Background(), "https://example.com/hooks/one")
	if err != nil {
		t.Fatalf("first Create() error = %v", err)
	}
	second, err := service.Create(context.Background(), "https://example.com/hooks/two")
	if err != nil {
		t.Fatalf("second Create() error = %v", err)
	}

	if first.Secret == "" || second.Secret == "" {
		t.Fatal("secret is empty")
	}
	if first.Secret == second.Secret {
		t.Error("two creates returned the same secret")
	}

	for _, secret := range []string{first.Secret, second.Secret} {
		decoded, err := base64.RawURLEncoding.DecodeString(secret)
		if err != nil {
			t.Fatalf("decode secret error = %v", err)
		}
		if len(decoded) != webhookEndpointSecretSize {
			t.Errorf("secret length = %d, want %d", len(decoded), webhookEndpointSecretSize)
		}
	}
}
