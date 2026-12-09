package postgres

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/vovkqw/notifyhub/internal/notification"
	"github.com/vovkqw/notifyhub/internal/store"
)

// WebhookEndpointRepository persists webhook endpoints.
type WebhookEndpointRepository struct {
	store *store.Store
}

// NewWebhookEndpointRepository builds a repository backed by s.
func NewWebhookEndpointRepository(s *store.Store) *WebhookEndpointRepository {
	return &WebhookEndpointRepository{store: s}
}

// Create inserts an endpoint and returns the stored row.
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

// Get returns a webhook endpoint by ID.
func (r *WebhookEndpointRepository) Get(ctx context.Context, id uuid.UUID) (notification.WebhookEndpoint, error) {
	row, err := r.store.Queries().GetWebhookEndpoint(ctx, toPgUUID(id))
	if err != nil {
		return notification.WebhookEndpoint{}, fmt.Errorf("get webhook endpoint %s: %w", id, mapError(err))
	}

	return webhookEndpointFromStore(row), nil
}

// List returns all webhook endpoints newest first.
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

// Disable marks an endpoint as disabled and returns the stored row.
func (r *WebhookEndpointRepository) Disable(ctx context.Context, id uuid.UUID) (notification.WebhookEndpoint, error) {
	row, err := r.store.Queries().DisableWebhookEndpoint(ctx, toPgUUID(id))
	if err != nil {
		return notification.WebhookEndpoint{}, fmt.Errorf("disable webhook endpoint %s: %w", id, mapError(err))
	}

	return webhookEndpointFromStore(row), nil
}

// Count returns the number of webhook endpoints.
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
