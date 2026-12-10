//go:build integration

package testinfra

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"
)

// RunWithPostgres запускает общий PostgreSQL, применяет миграции и выставляет
// DATABASE_URL для тестов пакета.
func RunWithPostgres(m *testing.M) int {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	postgresContainer, err := StartPostgres(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "testinfra: %v\n", err)
		return 1
	}

	if err := os.Setenv("DATABASE_URL", postgresContainer.DSN); err != nil {
		fmt.Fprintf(os.Stderr, "testinfra: set DATABASE_URL: %v\n", err)
		_ = CloseWithTimeout(postgresContainer.Close)
		return 1
	}

	code := m.Run()

	if err := CloseWithTimeout(postgresContainer.Close); err != nil {
		fmt.Fprintf(os.Stderr, "testinfra: close postgres: %v\n", err)
		if code == 0 {
			code = 1
		}
	}

	return code
}

// RunWithPostgresAndRabbit запускает PostgreSQL и RabbitMQ для тестов пакета.
func RunWithPostgresAndRabbit(m *testing.M) int {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	postgresContainer, err := StartPostgres(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "testinfra: %v\n", err)
		return 1
	}

	rabbitContainer, err := StartRabbit(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "testinfra: %v\n", err)
		_ = CloseWithTimeout(postgresContainer.Close)
		return 1
	}

	if err := os.Setenv("DATABASE_URL", postgresContainer.DSN); err != nil {
		fmt.Fprintf(os.Stderr, "testinfra: set DATABASE_URL: %v\n", err)
		_ = CloseWithTimeout(rabbitContainer.Close)
		_ = CloseWithTimeout(postgresContainer.Close)
		return 1
	}
	if err := os.Setenv("RABBITMQ_URL", rabbitContainer.URL); err != nil {
		fmt.Fprintf(os.Stderr, "testinfra: set RABBITMQ_URL: %v\n", err)
		_ = CloseWithTimeout(rabbitContainer.Close)
		_ = CloseWithTimeout(postgresContainer.Close)
		return 1
	}

	code := m.Run()

	if err := CloseWithTimeout(rabbitContainer.Close); err != nil {
		fmt.Fprintf(os.Stderr, "testinfra: close rabbitmq: %v\n", err)
		if code == 0 {
			code = 1
		}
	}
	if err := CloseWithTimeout(postgresContainer.Close); err != nil {
		fmt.Fprintf(os.Stderr, "testinfra: close postgres: %v\n", err)
		if code == 0 {
			code = 1
		}
	}

	return code
}

// RunWithMailHog запускает MailHog и выставляет SMTP_ADDR и MAILHOG_API_URL.
func RunWithMailHog(m *testing.M) int {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	mailHogContainer, err := StartMailHog(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "testinfra: %v\n", err)
		return 1
	}

	if err := os.Setenv("SMTP_ADDR", mailHogContainer.SMTPAddr); err != nil {
		fmt.Fprintf(os.Stderr, "testinfra: set SMTP_ADDR: %v\n", err)
		_ = CloseWithTimeout(mailHogContainer.Close)
		return 1
	}
	if err := os.Setenv("MAILHOG_API_URL", mailHogContainer.APIURL); err != nil {
		fmt.Fprintf(os.Stderr, "testinfra: set MAILHOG_API_URL: %v\n", err)
		_ = CloseWithTimeout(mailHogContainer.Close)
		return 1
	}

	code := m.Run()

	if err := CloseWithTimeout(mailHogContainer.Close); err != nil {
		fmt.Fprintf(os.Stderr, "testinfra: close mailhog: %v\n", err)
		if code == 0 {
			code = 1
		}
	}

	return code
}
