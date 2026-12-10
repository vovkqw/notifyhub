//go:build integration

package worker_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

const integrationLockQuery = `SELECT pg_advisory_lock(hashtextextended('notifyhub_integration', 0))`

// TestMain сериализует интеграционные пакеты, которые работают с одной БД.
func TestMain(m *testing.M) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		os.Exit(m.Run())
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)

	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		cancel()
		fmt.Fprintf(os.Stderr, "integration lock: connect: %v; running without lock\n", err)
		os.Exit(m.Run())
	}

	if _, err := conn.Exec(ctx, integrationLockQuery); err != nil {
		cancel()
		_ = conn.Close(context.Background())
		fmt.Fprintf(os.Stderr, "integration lock: acquire: %v\n", err)
		os.Exit(1)
	}
	cancel()

	code := m.Run()

	unlockCtx, unlockCancel := context.WithTimeout(context.Background(), 10*time.Second)
	_, _ = conn.Exec(unlockCtx, `SELECT pg_advisory_unlock(hashtextextended('notifyhub_integration', 0))`)
	unlockCancel()
	_ = conn.Close(context.Background())

	os.Exit(code)
}
