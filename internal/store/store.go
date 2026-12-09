// Package store даёт доступ к запросам sqlc и транзакциям БД.
package store

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Store держит пул соединений и сгенерированные запросы.
type Store struct {
	pool    *pgxpool.Pool
	queries *Queries
}

// NewStore собирает Store вокруг готового пула.
func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{
		pool:    pool,
		queries: New(pool),
	}
}

// Queries возвращает запросы без транзакции.
func (s *Store) Queries() *Queries {
	return s.queries
}

// WithTx выполняет fn в транзакции и коммитит только при успехе.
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
