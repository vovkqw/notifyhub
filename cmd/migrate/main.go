// Command migrate applies embedded SQL migrations to PostgreSQL.
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"

	"github.com/vovkqw/notifyhub/migrations"
)

const (
	commandTimeout = 30 * time.Second
	// migrationsDir is relative to migrations.FS, which embeds *.sql at its root.
	migrationsDir = "."
)

var errUsage = errors.New("usage: migrate <up|down|status|version>")

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() (err error) {
	command, err := parseCommand(os.Args[1:])
	if err != nil {
		return err
	}

	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return errors.New("DATABASE_URL: is required")
	}

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer func() {
		if closeErr := db.Close(); closeErr != nil && err == nil {
			err = fmt.Errorf("close database: %w", closeErr)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()

	if err := db.PingContext(ctx); err != nil {
		return fmt.Errorf("ping database: %w", err)
	}

	goose.SetBaseFS(migrations.FS)
	if err := goose.SetDialect("postgres"); err != nil {
		return fmt.Errorf("set goose dialect: %w", err)
	}
	goose.SetTableName("schema_migrations")

	switch command {
	case "up":
		err = goose.UpContext(ctx, db, migrationsDir)
	case "down":
		// "down" is the reset path used by make migrate-down; remove all migrations.
		err = goose.DownToContext(ctx, db, migrationsDir, 0)
	case "status":
		err = goose.StatusContext(ctx, db, migrationsDir)
	case "version":
		var version int64
		version, err = goose.GetDBVersionContext(ctx, db)
		if err == nil {
			fmt.Println(version)
		}
	}
	if err != nil {
		return fmt.Errorf("migrate %s: %w", command, err)
	}
	return nil
}

func parseCommand(args []string) (string, error) {
	if len(args) != 1 {
		return "", errUsage
	}
	switch args[0] {
	case "up", "down", "status", "version":
		return args[0], nil
	default:
		return "", fmt.Errorf("unknown command %q: %w", args[0], errUsage)
	}
}
