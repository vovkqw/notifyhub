# NotifyHub

Сервис асинхронной доставки email и webhook-уведомлений.

## Что уже есть

Локальная инфраструктура в Docker Compose: PostgreSQL, RabbitMQ, MailHog и Jaeger. API не подключён к PostgreSQL и RabbitMQ. HTTP-сервер на `:8081` отдаёт `GET /healthz`, gRPC-сервер на `:50051` предоставляет health-сервис; бизнес-RPC возвращают `Unimplemented`.

При `APP_ENV=dev` и `GRPC_REFLECTION=true` на gRPC-сервере включён reflection.

`make up` поднимает только инфраструктуру. Приложение запускается отдельно и читает переменные из окружения; `.env` автоматически не загружается:

```sh
cp .env.example .env
set -a; . ./.env; set +a
go run ./cmd/api
```

HTTP слушает `:8081`, gRPC — `:50051`. Переменные в `.env.example` предназначены только для локальной разработки.

## Требования

Go 1.27, Docker Desktop с Docker Compose, GNU make.

## Быстрый старт

```sh
cp .env.example .env
make up
make ps
make migrate-up
```

`make up` ждёт, пока все четыре контейнера станут healthy. `make ps` показывает статус.

## Порты

| Сервис | Адрес |
|---|---|
| PostgreSQL | `localhost:5433`, база и пользователь `notifyhub`, пароль из `.env` |
| RabbitMQ AMQP | `localhost:5672` |
| RabbitMQ Management UI | `http://localhost:15672` |
| RabbitMQ metrics | `http://localhost:15692/metrics` |
| MailHog SMTP | `localhost:1025` |
| MailHog UI и API | `http://localhost:8025` |
| Jaeger UI | `http://localhost:16686` |
| OTLP gRPC | `localhost:4317` |
| OTLP HTTP | `localhost:4318` |
| API (HTTP) | `http://localhost:8081`, `GET /healthz` |
| gRPC | `localhost:50051` |

## Проверка gRPC

Health-сервис доступен без API-ключа:

```sh
grpcurl -plaintext localhost:50051 grpc.health.v1.Health/Check
```

Бизнес-RPC требуют заголовок `x-api-key`. При включённом reflection список сервисов можно получить командой `grpcurl -plaintext localhost:50051 list`.

## Миграции

```sh
make migrate-up
make migrate-down
make migrate-status
make migrate-version
```

Миграции встроены в `cmd/migrate`; `DATABASE_URL` берётся из `.env`. `make migrate-down` откатывает все миграции. Повторный `make migrate-up` не падает.

## Остановка

```sh
make down
make down-v
```

`make down` останавливает контейнеры и сохраняет данные. `make down-v` удаляет контейнеры и volume. `make down -v` не работает: GNU make перехватывает `-v` как свой флаг; используйте `make down-v`.

`make sqlc` генерирует typed-запросы из `internal/store/queries`, `make proto` проверяет proto-контракты и генерирует код в `gen`. Документация: [SPEC.md](docs/SPEC.md), [DECISIONS.md](docs/DECISIONS.md).
