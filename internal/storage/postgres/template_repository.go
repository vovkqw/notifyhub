package postgres

import (
	"context"
	"fmt"

	"github.com/vovkqw/notifyhub/internal/notification"
	"github.com/vovkqw/notifyhub/internal/store"
)

// TemplateRepository reads notification templates.
type TemplateRepository struct {
	store *store.Store
}

// NewTemplateRepository builds a repository backed by s.
func NewTemplateRepository(s *store.Store) *TemplateRepository {
	return &TemplateRepository{store: s}
}

// Get returns a template by slug.
func (r *TemplateRepository) Get(ctx context.Context, slug string) (notification.Template, error) {
	row, err := r.store.Queries().GetTemplate(ctx, slug)
	if err != nil {
		return notification.Template{}, fmt.Errorf("get template %q: %w", slug, mapError(err))
	}

	return notification.Template{
		Slug:      row.Slug,
		Channel:   row.Channel,
		Subject:   row.Subject,
		Body:      row.Body,
		CreatedAt: timestamptzFromPg(row.CreatedAt),
		UpdatedAt: timestamptzFromPg(row.UpdatedAt),
	}, nil
}
