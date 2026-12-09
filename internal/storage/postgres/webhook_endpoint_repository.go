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

// Create вставляет endpoint в пределах лимита и возвращает сохранённую строку.
func (r *WebhookEndpointRepository) Create(
	ctx context.Context,
	endpoint notification.WebhookEndpoint,
	nonce, ciphertext []byte,
	limit int,
) (notification.WebhookEndpoint, error) {
	if endpoint.ID == uuid.Nil {
		return notification.WebhookEndpoint{}, fmt.Errorf("create webhook endpoint: %w: endpoint ID is required", notification.ErrInvalidArgument)
	}

	var created store.WebhookEndpoint

	err := r.store.WithTx(ctx, func(q *store.Queries) error {
		if err := q.LockWebhookEndpointsLimit(ctx); err != nil {
			return fmt.Errorf("lock webhook endpoints limit: %w", mapError(err))
		}

		count, err := q.CountWebhookEndpoints(ctx)
		if err != nil {
			return fmt.Errorf("count webhook endpoints: %w", mapError(err))
		}
		if count >= int64(limit) {
			return fmt.Errorf("%w: count %d, limit %d", notification.ErrEndpointLimit, count, limit)
		}

		created, err = q.CreateWebhookEndpoint(ctx, store.CreateWebhookEndpointParams{
			ID:               toPgUUID(endpoint.ID),
			Url:              endpoint.URL,
			SecretNonce:      nonce,
			SecretCiphertext: ciphertext,
		})
		if err != nil {
			return fmt.Errorf("insert webhook endpoint: %w", mapError(err))
		}

		return nil
	})
	if err != nil {
		return notification.WebhookEndpoint{}, fmt.Errorf("create webhook endpoint: %w", err)
	}

	return webhookEndpointFromStore(created), nil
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
