// Package store provides access to sqlc queries and database transactions.
package store

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Store owns the connection pool and the generated query handle.
type Store struct {
	pool    *pgxpool.Pool
	queries *Queries
}

// NewStore builds a Store around an existing pool.
func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{
		pool:    pool,
		queries: New(pool),
	}
}

// Queries returns the non-transactional query handle.
func (s *Store) Queries() *Queries {
	return s.queries
}

// WithTx runs fn in a transaction and commits only when fn succeeds.
func (s *Store) WithTx(ctx context.Context, fn func(q *Queries) error) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	if err := fn(New(tx)); err != nil {
		return err
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}

	return nil
}
