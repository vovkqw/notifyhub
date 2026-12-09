package postgres

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/vovkqw/notifyhub/internal/notification"
	"github.com/vovkqw/notifyhub/internal/store"
)

// WebhookEndpointRepository хранит webhook endpoint'ы.
type WebhookEndpointRepository struct {
	store *store.Store
}

// NewWebhookEndpointRepository собирает репозиторий поверх s.
func NewWebhookEndpointRepository(s *store.Store) *WebhookEndpointRepository {
	return &WebhookEndpointRepository{store: s}
}

// Create вставляет endpoint и возвращает сохранённую строку.
func (r *WebhookEndpointRepository) Create(ctx context.Context, url string, nonce, ciphertext []byte) (notification.WebhookEndpoint, error) {
	row, err := r.store.Queries().CreateWebhookEndpoint(ctx, store.CreateWebhookEndpointParams{
		Url:              url,
		SecretNonce:      nonce,
		SecretCiphertext: ciphertext,
	})
	if err != nil {
		return notification.WebhookEndpoint{}, fmt.Errorf("create webhook endpoint: %w", mapError(err))
	}

	return webhookEndpointFromStore(row), nil
}

// Get возвращает webhook endpoint по ID.
func (r *WebhookEndpointRepository) Get(ctx context.Context, id uuid.UUID) (notification.WebhookEndpoint, error) {
	row, err := r.store.Queries().GetWebhookEndpoint(ctx, toPgUUID(id))
	if err != nil {
		return notification.WebhookEndpoint{}, fmt.Errorf("get webhook endpoint %s: %w", id, mapError(err))
	}

	return webhookEndpointFromStore(row), nil
}

// List возвращает все webhook endpoint'ы, сначала новые.
func (r *WebhookEndpointRepository) List(ctx context.Context) ([]notification.WebhookEndpoint, error) {
	rows, err := r.store.Queries().ListWebhookEndpoints(ctx)
	if err != nil {
		return nil, fmt.Errorf("list webhook endpoints: %w", mapError(err))
	}

	result := make([]notification.WebhookEndpoint, 0, len(rows))
	for _, row := range rows {
		result = append(result, webhookEndpointFromStore(row))
	}

	return result, nil
}

// Disable помечает endpoint выключенным и возвращает сохранённую строку.
func (r *WebhookEndpointRepository) Disable(ctx context.Context, id uuid.UUID) (notification.WebhookEndpoint, error) {
	row, err := r.store.Queries().DisableWebhookEndpoint(ctx, toPgUUID(id))
	if err != nil {
		return notification.WebhookEndpoint{}, fmt.Errorf("disable webhook endpoint %s: %w", id, mapError(err))
	}

	return webhookEndpointFromStore(row), nil
}

// Count возвращает число webhook endpoint'ов.
func (r *WebhookEndpointRepository) Count(ctx context.Context) (int64, error) {
	count, err := r.store.Queries().CountWebhookEndpoints(ctx)
	if err != nil {
		return 0, fmt.Errorf("count webhook endpoints: %w", mapError(err))
	}

	return count, nil
}

func webhookEndpointFromStore(row store.WebhookEndpoint) notification.WebhookEndpoint {
	return notification.WebhookEndpoint{
		ID:               uuidFromPg(row.ID),
		URL:              row.Url,
		SecretNonce:      row.SecretNonce,
		SecretCiphertext: row.SecretCiphertext,
		Enabled:          row.Enabled,
		CreatedAt:        timestamptzFromPg(row.CreatedAt),
		UpdatedAt:        timestamptzFromPg(row.UpdatedAt),
	}
}
