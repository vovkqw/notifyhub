package postgres

import (
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/vovkqw/notifyhub/internal/notification"
)

func TestMapError(t *testing.T) {
	unknown := errors.New("boom")
	unique := &pgconn.PgError{Code: uniqueViolationCode}

	tests := []struct {
		name        string
		err         error
		want        error
		wantUnknown bool
	}{
		{name: "nil"},
		{name: "no rows", err: pgx.ErrNoRows, want: notification.ErrNotFound},
		{name: "wrapped no rows", err: fmt.Errorf("query: %w", pgx.ErrNoRows), want: notification.ErrNotFound},
		{name: "unique violation", err: unique, want: notification.ErrConflict},
		{name: "wrapped unique violation", err: fmt.Errorf("insert: %w", unique), want: notification.ErrConflict},
		{name: "unknown", err: unknown, wantUnknown: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := mapError(tt.err)
			switch {
			case tt.err == nil:
				if got != nil {
					t.Fatalf("mapError(nil) = %v, want nil", got)
				}
			case tt.wantUnknown:
				if !errors.Is(got, unknown) {
					t.Fatalf("mapError(%v) = %v, want original error", tt.err, got)
				}
			default:
				if !errors.Is(got, tt.want) {
					t.Fatalf("mapError(%v) = %v, want %v", tt.err, got, tt.want)
				}
				if tt.want == notification.ErrNotFound && !errors.Is(got, pgx.ErrNoRows) {
					t.Fatalf("mapError(%v) = %v, lost original no-rows cause", tt.err, got)
				}
				if tt.want == notification.ErrConflict {
					var pgErr *pgconn.PgError
					if !errors.As(got, &pgErr) {
						t.Fatalf("mapError(%v) = %v, lost pg error cause", tt.err, got)
					}
				}
			}
		})
	}
}

func TestMapIdempotencyError(t *testing.T) {
	t.Run("unique violation", func(t *testing.T) {
		cause := &pgconn.PgError{Code: uniqueViolationCode}
		got := mapIdempotencyError(cause)
		if !errors.Is(got, notification.ErrIdempotencyConflict) {
			t.Fatalf("mapIdempotencyError(unique) = %v, want ErrIdempotencyConflict", got)
		}
		if errors.Is(got, notification.ErrConflict) {
			t.Fatalf("mapIdempotencyError(unique) = %v, must not be ErrConflict", got)
		}
		var pgErr *pgconn.PgError
		if !errors.As(got, &pgErr) {
			t.Fatalf("mapIdempotencyError(unique) = %v, lost pg error cause", got)
		}
	})

	t.Run("no rows", func(t *testing.T) {
		got := mapIdempotencyError(pgx.ErrNoRows)
		if !errors.Is(got, notification.ErrNotFound) {
			t.Fatalf("mapIdempotencyError(pgx.ErrNoRows) = %v, want ErrNotFound", got)
		}
	})

	t.Run("unknown", func(t *testing.T) {
		unknown := errors.New("boom")
		if got := mapIdempotencyError(unknown); got != unknown {
			t.Fatalf("mapIdempotencyError(unknown) = %v, want original error", got)
		}
	})

	t.Run("nil", func(t *testing.T) {
		if got := mapIdempotencyError(nil); got != nil {
			t.Fatalf("mapIdempotencyError(nil) = %v, want nil", got)
		}
	})
}
