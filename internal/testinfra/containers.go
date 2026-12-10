//go:build integration

package testinfra

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"time"

	// Регистрирует pgx-драйвер для database/sql, который использует goose.
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/modules/rabbitmq"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/vovkqw/notifyhub/migrations"
)

const (
	postgresImage = "postgres:17-alpine"
	rabbitImage   = "rabbitmq:4.1-management"
	mailHogImage  = "mailhog/mailhog:v1.0.1"
)

// PostgresContainer содержит DSN чистой базы с применёнными миграциями.
type PostgresContainer struct {
	container *postgres.PostgresContainer
	DSN       string
}

// StartPostgres запускает PostgreSQL, применяет миграции и возвращает DSN.
func StartPostgres(ctx context.Context) (*PostgresContainer, error) {
	container, err := postgres.Run(
		ctx,
		postgresImage,
		postgres.WithDatabase("notifyhub"),
		postgres.WithUsername("notifyhub"),
		postgres.WithPassword("notifyhub"),
		postgres.BasicWaitStrategies(),
	)
	if err != nil {
		return nil, fmt.Errorf("start postgres container: %w", err)
	}

	dsn, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		_ = container.Terminate(context.Background())
		return nil, fmt.Errorf("postgres connection string: %w", err)
	}

	if err := migrate(ctx, dsn); err != nil {
		_ = container.Terminate(context.Background())
		return nil, err
	}

	return &PostgresContainer{container: container, DSN: dsn}, nil
}

// Close останавливает контейнер PostgreSQL.
func (p *PostgresContainer) Close(ctx context.Context) error {
	if p == nil || p.container == nil {
		return nil
	}

	return p.container.Terminate(ctx)
}

func migrate(ctx context.Context, dsn string) error {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return fmt.Errorf("open database for migrations: %w", err)
	}
	defer func() {
		_ = db.Close()
	}()

	if err := db.PingContext(ctx); err != nil {
		return fmt.Errorf("ping database for migrations: %w", err)
	}

	goose.SetBaseFS(migrations.FS)
	if err := goose.SetDialect("postgres"); err != nil {
		return fmt.Errorf("set goose dialect: %w", err)
	}
	goose.SetTableName("schema_migrations")

	if err := goose.UpContext(ctx, db, "."); err != nil {
		return fmt.Errorf("apply migrations: %w", err)
	}

	return nil
}

// RabbitContainer содержит URL RabbitMQ с management plugin.
type RabbitContainer struct {
	container *rabbitmq.RabbitMQContainer
	URL       string
}

// StartRabbit запускает RabbitMQ и возвращает AMQP URL.
func StartRabbit(ctx context.Context) (*RabbitContainer, error) {
	container, err := rabbitmq.Run(ctx, rabbitImage)
	if err != nil {
		return nil, fmt.Errorf("start rabbitmq container: %w", err)
	}

	url, err := container.AmqpURL(ctx)
	if err != nil {
		_ = container.Terminate(context.Background())
		return nil, fmt.Errorf("rabbitmq AMQP URL: %w", err)
	}

	return &RabbitContainer{container: container, URL: url}, nil
}

// Close останавливает контейнер RabbitMQ.
func (r *RabbitContainer) Close(ctx context.Context) error {
	if r == nil || r.container == nil {
		return nil
	}

	return r.container.Terminate(ctx)
}

// MailHogContainer содержит SMTP и HTTP адреса MailHog.
type MailHogContainer struct {
	container testcontainers.Container
	SMTPAddr  string
	APIURL    string
}

// StartMailHog запускает MailHog и ждёт готовности HTTP API.
func StartMailHog(ctx context.Context) (*MailHogContainer, error) {
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        mailHogImage,
			ExposedPorts: []string{"1025/tcp", "8025/tcp"},
			WaitingFor: wait.ForHTTP("/api/v2/messages").
				WithPort("8025/tcp").
				WithStartupTimeout(60 * time.Second),
		},
		Started: true,
	})
	if err != nil {
		return nil, fmt.Errorf("start mailhog container: %w", err)
	}

	host, err := container.Host(ctx)
	if err != nil {
		_ = container.Terminate(context.Background())
		return nil, fmt.Errorf("mailhog host: %w", err)
	}

	smtpPort, err := container.MappedPort(ctx, "1025/tcp")
	if err != nil {
		_ = container.Terminate(context.Background())
		return nil, fmt.Errorf("mailhog SMTP port: %w", err)
	}

	apiPort, err := container.MappedPort(ctx, "8025/tcp")
	if err != nil {
		_ = container.Terminate(context.Background())
		return nil, fmt.Errorf("mailhog API port: %w", err)
	}

	smtpAddr := net.JoinHostPort(host, smtpPort.Port())
	apiURL := "http://" + net.JoinHostPort(host, apiPort.Port())

	return &MailHogContainer{
		container: container,
		SMTPAddr:  smtpAddr,
		APIURL:    apiURL,
	}, nil
}

// Close останавливает контейнер MailHog.
func (m *MailHogContainer) Close(ctx context.Context) error {
	if m == nil || m.container == nil {
		return nil
	}

	return m.container.Terminate(ctx)
}

// CloseWithTimeout останавливает контейнер с ограничением времени.
func CloseWithTimeout(terminate func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	return terminate(ctx)
}
