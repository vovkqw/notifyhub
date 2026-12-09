//go:build integration

package notification_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/vovkqw/notifyhub/internal/notification"
	"github.com/vovkqw/notifyhub/internal/secretbox"
	"github.com/vovkqw/notifyhub/internal/storage/postgres"
	"github.com/vovkqw/notifyhub/internal/store"
)

type webhookEndpointIntegrationEnv struct {
	pool    *pgxpool.Pool
	store   *store.Store
	service *notification.WebhookEndpointService
	key     []byte
	created []uuid.UUID
}

func TestWebhookEndpointIntegrationCreateListDisable(t *testing.T) {
	env := setupWebhookEndpointIntegration(t)
	ctx := context.Background()

	created, err := env.service.Create(ctx, "HTTPS://Example.COM/hooks/a?x=1#frag")
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	env.track(created.Endpoint.ID)

	const wantURL = "https://example.com/hooks/a?x=1"

	if created.Endpoint.ID == uuid.Nil {
		t.Error("endpoint ID is nil")
	}
	if created.Endpoint.URL != wantURL {
		t.Errorf("endpoint URL = %q, want %q", created.Endpoint.URL, wantURL)
	}
	if !created.Endpoint.Enabled {
		t.Error("endpoint is not enabled")
	}

	if strings.Contains(created.Secret, "=") {
		t.Errorf("secret %q contains padding", created.Secret)
	}
	secretBytes, err := base64.RawURLEncoding.DecodeString(created.Secret)
	if err != nil {
		t.Fatalf("decode secret: %v", err)
	}
	if len(secretBytes) != 32 {
		t.Fatalf("secret length = %d bytes, want 32", len(secretBytes))
	}

	var (
		storedID   pgtype.UUID
		storedURL  string
		nonce      []byte
		ciphertext []byte
		enabled    bool
		createdAt  time.Time
		updatedAt  time.Time
	)

	err = env.pool.QueryRow(ctx, `
		SELECT id, url, secret_nonce, secret_ciphertext, enabled, created_at, updated_at
		FROM webhook_endpoints
		WHERE id = $1::uuid
	`, created.Endpoint.ID.String()).Scan(
		&storedID,
		&storedURL,
		&nonce,
		&ciphertext,
		&enabled,
		&createdAt,
		&updatedAt,
	)
	if err != nil {
		t.Fatalf("read stored endpoint: %v", err)
	}

	if !storedID.Valid || uuid.UUID(storedID.Bytes) != created.Endpoint.ID {
		t.Errorf("stored ID = %v, want %s", storedID.Bytes, created.Endpoint.ID)
	}
	if storedURL != wantURL {
		t.Errorf("stored URL = %q, want %q", storedURL, wantURL)
	}
	if len(nonce) != secretbox.NonceSize {
		t.Errorf("stored nonce length = %d bytes, want %d", len(nonce), secretbox.NonceSize)
	}
	if len(ciphertext) == 0 {
		t.Error("stored ciphertext is empty")
	}
	if bytes.Equal(nonce, secretBytes) {
		t.Error("stored nonce equals the secret")
	}
	if bytes.Equal(ciphertext, secretBytes) {
		t.Error("stored ciphertext equals the secret")
	}

	endpointID := created.Endpoint.ID

	opened, err := secretbox.Open(env.key, nonce, ciphertext, endpointID[:])
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	if !bytes.Equal(opened, secretBytes) {
		t.Errorf("opened secret = %x, want %x", opened, secretBytes)
	}

	otherID := uuid.New()
	if _, err := secretbox.Open(env.key, nonce, ciphertext, otherID[:]); !errors.Is(err, secretbox.ErrDecrypt) {
		t.Fatalf("Open(other AAD) error = %v, want ErrDecrypt", err)
	}

	endpoints, err := env.service.List(ctx)
	if err != nil {
		t.Fatalf("List() error = %v", err)
	}

	var listed *notification.WebhookEndpoint
	for i := range endpoints {
		if endpoints[i].ID == endpointID {
			listed = &endpoints[i]
			break
		}
	}
	if listed == nil {
		t.Fatalf("created endpoint %s is missing from List()", endpointID)
	}
	if listed.URL != wantURL {
		t.Errorf("listed URL = %q, want %q", listed.URL, wantURL)
	}
	if !listed.Enabled {
		t.Error("listed endpoint is not enabled")
	}
	if listed.CreatedAt.IsZero() {
		t.Error("listed created_at is zero")
	}
	if !listed.CreatedAt.Equal(created.Endpoint.CreatedAt) {
		t.Errorf("listed created_at = %s, want %s", listed.CreatedAt, created.Endpoint.CreatedAt)
	}

	disabled, err := env.service.Disable(ctx, endpointID)
	if err != nil {
		t.Fatalf("first Disable() error = %v", err)
	}
	if disabled.Enabled {
		t.Error("endpoint is enabled after first Disable()")
	}

	disabledAgain, err := env.service.Disable(ctx, endpointID)
	if err != nil {
		t.Fatalf("second Disable() error = %v", err)
	}
	if disabledAgain.Enabled {
		t.Error("endpoint is enabled after second Disable()")
	}
	if !disabledAgain.UpdatedAt.Equal(disabled.UpdatedAt) {
		t.Errorf("second Disable() updated_at = %s, want %s", disabledAgain.UpdatedAt, disabled.UpdatedAt)
	}

	if _, err := env.service.Disable(ctx, uuid.New()); !errors.Is(err, notification.ErrNotFound) {
		t.Fatalf("Disable(missing) error = %v, want ErrNotFound", err)
	}
}

func TestWebhookEndpointIntegrationLimit(t *testing.T) {
	env := setupWebhookEndpointIntegration(t)
	ctx := context.Background()

	const limit = 100

	current := env.count(t)
	if current > limit {
		t.Fatalf(
			"webhook_endpoints contains %d rows, limit test requires at most %d; refusing to truncate",
			current,
			limit,
		)
	}

	fillerIDs := make([]uuid.UUID, 0, limit-int(current))

	for current < limit {
		fillerID := uuid.New()
		nonce := make([]byte, secretbox.NonceSize)
		copy(nonce, fillerID[:secretbox.NonceSize])

		row, err := env.store.Queries().CreateWebhookEndpoint(ctx, store.CreateWebhookEndpointParams{
			ID:               pgtype.UUID{Bytes: fillerID, Valid: true},
			Url:              fmt.Sprintf("https://filler-%s.example.test/hooks/%d", uuid.NewString(), current),
			SecretNonce:      nonce,
			SecretCiphertext: []byte("filler-" + uuid.NewString()),
		})
		if err != nil {
			t.Fatalf("create filler endpoint: %v", err)
		}
		if !row.ID.Valid {
			t.Fatal("created filler endpoint has invalid ID")
		}

		env.track(fillerID)
		fillerIDs = append(fillerIDs, fillerID)
		current++
	}

	if got := env.count(t); got != limit {
		t.Fatalf("endpoint count = %d, want %d", got, limit)
	}

	result, err := env.service.Create(ctx, "https://limit-"+uuid.NewString()+".example.test/hooks")
	if !errors.Is(err, notification.ErrEndpointLimit) {
		t.Fatalf("Create() at limit error = %v, want ErrEndpointLimit", err)
	}
	if result.Secret != "" {
		t.Errorf("Create() at limit returned secret %q, want empty", result.Secret)
	}
	if result.Endpoint.ID != uuid.Nil {
		t.Errorf("Create() at limit returned endpoint %s, want zero", result.Endpoint.ID)
	}
	if got := env.count(t); got != limit {
		t.Fatalf("endpoint count after rejected Create() = %d, want %d", got, limit)
	}

	if len(fillerIDs) == 0 {
		t.Fatalf(
			"webhook_endpoints already contains %d rows, no test-owned filler to remove; refusing to touch other rows",
			limit,
		)
	}

	removedID := fillerIDs[0]
	if _, err := env.pool.Exec(ctx, `DELETE FROM webhook_endpoints WHERE id = $1::uuid`, removedID.String()); err != nil {
		t.Fatalf("delete filler endpoint %s: %v", removedID, err)
	}
	if got := env.count(t); got != limit-1 {
		t.Fatalf("endpoint count after removing filler = %d, want %d", got, limit-1)
	}

	type createResult struct {
		result notification.CreateWebhookEndpointResult
		err    error
	}

	const callers = 2

	results := make(chan createResult, callers)
	start := make(chan struct{})

	var wg sync.WaitGroup

	wg.Add(callers)
	for i := 0; i < callers; i++ {
		rawURL := fmt.Sprintf("https://concurrent-%s.example.test/hooks/%d", uuid.NewString(), i)
		go func() {
			defer wg.Done()
			<-start

			created, err := env.service.Create(ctx, rawURL)
			results <- createResult{result: created, err: err}
		}()
	}

	close(start)
	wg.Wait()
	close(results)

	var successes, limitErrors int

	for res := range results {
		switch {
		case res.err == nil:
			successes++
			if res.result.Secret == "" {
				t.Error("successful concurrent Create() returned empty secret")
			}
			if res.result.Endpoint.ID == uuid.Nil {
				t.Error("successful concurrent Create() returned nil endpoint ID")
			}
			env.track(res.result.Endpoint.ID)
		case errors.Is(res.err, notification.ErrEndpointLimit):
			limitErrors++
			if res.result.Secret != "" {
				t.Errorf("rejected concurrent Create() returned secret %q, want empty", res.result.Secret)
			}
		default:
			t.Errorf("unexpected concurrent Create() error = %v", res.err)
		}
	}

	if successes != 1 {
		t.Errorf("successful concurrent Create() calls = %d, want 1", successes)
	}
	if limitErrors != 1 {
		t.Errorf("rejected concurrent Create() calls = %d, want 1", limitErrors)
	}
	if got := env.count(t); got != limit {
		t.Errorf("final endpoint count = %d, want %d", got, limit)
	}
}

func TestWebhookEndpointIntegrationURLValidation(t *testing.T) {
	env := setupWebhookEndpointIntegration(t)
	ctx := context.Background()

	before := env.count(t)

	urls := []string{
		"file:///tmp/x",
		"https://user:pass@example.com/x",
		"example.com/x",
		"https://exämple.com/x",
	}

	for _, rawURL := range urls {
		result, err := env.service.Create(ctx, rawURL)
		if !errors.Is(err, notification.ErrInvalidArgument) {
			t.Errorf("Create(%q) error = %v, want ErrInvalidArgument", rawURL, err)
		}
		if result.Secret != "" {
			t.Errorf("Create(%q) returned secret %q, want empty", rawURL, result.Secret)
		}
		if result.Endpoint.ID != uuid.Nil {
			t.Errorf("Create(%q) returned endpoint %s, want zero", rawURL, result.Endpoint.ID)
		}
	}

	if after := env.count(t); after != before {
		t.Errorf("endpoint count after invalid URLs = %d, want %d", after, before)
	}
}

func setupWebhookEndpointIntegration(t *testing.T) *webhookEndpointIntegrationEnv {
	t.Helper()

	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL is not set; skipping integration test")
	}

	ctx := context.Background()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("create pool: %v", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		t.Fatalf("ping database: %v", err)
	}

	st := store.NewStore(pool)
	key := bytes.Repeat([]byte{0x42}, secretbox.KeySize)
	service, err := notification.NewWebhookEndpointService(postgres.NewWebhookEndpointRepository(st), key)
	if err != nil {
		pool.Close()
		t.Fatalf("create webhook endpoint service: %v", err)
	}

	env := &webhookEndpointIntegrationEnv{
		pool:    pool,
		store:   st,
		service: service,
		key:     key,
	}

	t.Cleanup(func() {
		env.cleanup(t)
		pool.Close()
	})

	return env
}

func (e *webhookEndpointIntegrationEnv) track(id uuid.UUID) {
	if id == uuid.Nil {
		return
	}

	e.created = append(e.created, id)
}

func (e *webhookEndpointIntegrationEnv) count(t *testing.T) int64 {
	t.Helper()

	count, err := e.store.Queries().CountWebhookEndpoints(context.Background())
	if err != nil {
		t.Fatalf("count webhook endpoints: %v", err)
	}

	return count
}

func (e *webhookEndpointIntegrationEnv) cleanup(t *testing.T) {
	t.Helper()

	if len(e.created) == 0 {
		return
	}

	ids := make([]string, len(e.created))
	for i, id := range e.created {
		ids[i] = id.String()
	}

	if _, err := e.pool.Exec(
		context.Background(),
		`DELETE FROM webhook_endpoints WHERE id = ANY($1::uuid[])`,
		ids,
	); err != nil {
		t.Errorf("delete webhook endpoints: %v", err)
	}
}
