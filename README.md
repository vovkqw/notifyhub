[![CI](https://github.com/vovkqw/notifyhub/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/vovkqw/notifyhub/actions/workflows/ci.yml)
![Go](https://img.shields.io/badge/Go-1.27-00ADD8)

# NotifyHub

NotifyHub принимает email- и webhook-уведомления, сохраняет их в PostgreSQL
и доставляет асинхронно через RabbitMQ. Клиент получает `202 Accepted` и ID,
а дальнейшую судьбу уведомления видит через API, метрики и трассировку.

Доставка **at-least-once**, не exactly-once. После падения процесса возможен
повтор с тем же delivery ID; получатель должен дедуплицировать его.
Стек: Go 1.27, gRPC + grpc-gateway, PostgreSQL 17, RabbitMQ 4.1,
OpenTelemetry + Jaeger, Prometheus + Grafana, Docker Compose.
![demo](docs/img/demo.gif)

## Что внутри

- REST + gRPC, idempotency, scheduled, cancel и cursor-пагинация.
- Transactional outbox, TTL retry, DLQ и replay.
- At-least-once delivery ID в email `Message-ID` и webhook header.
- HMAC, SSRF guard, AES-GCM secret, OTel trace, Prometheus и Grafana.

## Схема

```mermaid
flowchart LR
    C[Client] --> A[API]
    A -->|transaction| P[(PostgreSQL)]
    P --> O[Outbox relay]
    O -->|persistent publish| R[(RabbitMQ)]
    R --> W[Worker]
    W --> E[Email provider]
    W --> H[Webhook provider]
    W -->|retry / DLQ| R
    A --> M[Metrics]
    O --> M
    W --> M
    M --> PR[Prometheus]
    PR --> G[Grafana]
    A -. traces .-> J[Jaeger]
    O -. traces .-> J
    W -. traces .-> J
```

## Быстрый старт

Нужны Go 1.27, Docker Desktop/Docker Engine с Compose и GNU make.

```sh
cp .env.example .env
make up
make check
```

`make up` собирает и поднимает весь стек, применяет миграции и ждёт healthy.
API: `http://localhost:8081`, gRPC: `localhost:50051`, MailHog:
`http://localhost:8025`, Jaeger: `http://localhost:16686`, Prometheus:
`http://localhost:9090`, Grafana: `http://localhost:3000` (`admin`/`admin`
из `.env`). `make ps` показывает статус, `make down` останавливает стек,
`make down-v` удаляет и volumes.

## API

Все бизнес-запросы требуют `X-API-Key`; create также требует
`Idempotency-Key`.

```sh
curl -X POST http://localhost:8081/v1/notifications \
  -H 'Content-Type: application/json' \
  -H 'X-API-Key: dev-api-key-change-me-123456' \
  -H 'Idempotency-Key: welcome-1' \
  -d '{"email":{"address":"user@example.com"},"template":"welcome","data":{"name":"Ada"}}'
```

```sh
curl http://localhost:8081/v1/notifications/<id> \
  -H 'X-API-Key: dev-api-key-change-me-123456'
curl 'http://localhost:8081/v1/notifications?status=STATUS_PENDING&page_size=20' \
  -H 'X-API-Key: dev-api-key-change-me-123456'
curl -X POST http://localhost:8081/v1/notifications/<id>/cancel \
  -H 'X-API-Key: dev-api-key-change-me-123456'
```

Webhook endpoint создаётся через `POST /v1/webhook-endpoints`; секрет
показывается один раз. Отложенная доставка задаётся `scheduled_at`;
`Idempotency-Key` с тем же телом возвращает тот же ID, с другим телом -
`409 IDEMPOTENCY_CONFLICT`.

Полный контракт, коды ошибок и модель данных: [docs/SPEC.md](docs/SPEC.md).

## Retry, DLQ и replay

По умолчанию 5 попыток: `5s, 30s, 2m, 10m`. Временные ошибки уходят в
`notify.retry.<channel>.<delay>`, затем возвращаются в delivery. Постоянные
ошибки и исчерпание попыток попадают в `notify.dlq.<channel>`:

```sh
make replay ARGS='--channel email --limit 10 --dry-run'
make replay ARGS='--channel email --limit 10 --notification <id> --reason "provider recovered" --yes'
```

Replay сбрасывает уведомление в `pending`, создаёт новый delivery ID и
пишет запись в `replay_audit`. `--yes` обязателен для фактического replay.
Операционные сценарии: [docs/RUNBOOK.md](docs/RUNBOOK.md).

## Метрики и dashboard

Метрики отдаются на `:9191`, `:9192` и `:9193` (API, outbox, worker);
публичный API на `:8081` метрики не отдаёт. Prometheus скрейпит приложения
и RabbitMQ каждые 5 секунд. Grafana получает datasource и dashboard через
provisioning.

Метрики локализуют проблему: API, outbox lag, очередь, retry, DLQ, provider
или worker. Alerts: `NotifyHubDLQNotEmpty`, `NotifyHubOutboxLag`,
`NotifyHubDeliveryErrorRate`, `NotifyHubQueueBacklog`, `NotifyHubNoConsumers`,
`NotifyHubReconnectStorm`.

![dashboard](docs/img/dashboard.png)

## Тесты и CI

```sh
make test                 # unit, без Docker
make test-integration     # testcontainers PG/RabbitMQ/MailHog
make e2e                  # полный сценарий на compose
make coverage             # пороги domain 80%, overall 65%
```

CI (`.github/workflows/ci.yml`) запускает 6 jobs: lint, unit, integration,
e2e, build и security. `make check` - быстрый локальный набор: формат,
vet, unit-тесты и сборка. Coverage и исходные результаты: `bench/results.txt`.

## Производительность

Локальный стенд, Apple M5, Docker Desktop, ghz на той же машине. Это не SLA:

| Сценарий | Результат |
|---|---|
| Create 100 rps, 2m | p50 3.42 ms, p95 4.95 ms, p99 6.42 ms, 0 ошибок |
| Create 200 rps, 2m | p50 1.70 ms, p95 3.42 ms, p99 8.39 ms, 0 ошибок |
| Worker 8/16/32 | 668 / 1305 / 2410 attempts/s, receiver delay 10 ms |
| Outbox 10k | 70.86 events/s, worker остановлен |
| Soak 100 rps, 10m | 60000 OK, p99 5.21 ms, 60000 delivered |

Основное узкое место в локальном замере - outbox relay при глубокой очереди;
API и worker при 100-200 rps не насыщены. Подробности, команды и оговорки:
[bench/results.txt](bench/results.txt).

## Ограничения

- Один инстанс каждого сервиса; HA, multi-region и Kubernetes не входят в v1.
- Один статический API key; пользователей, ролей и мультитенантности нет.
- Email только `text/plain`; вложения не поддерживаются.
- Доставка at-least-once; exactly-once нет.
- Метрики, `/healthz` и `/metrics` не имеют аутентификации и рассчитаны на
  локальный стенд.
- Локальные цифры и Docker Desktop не являются SLA.

Документация: [SPEC](docs/SPEC.md), [DECISIONS](docs/DECISIONS.md),
[RUNBOOK](docs/RUNBOOK.md), [QUEUES](docs/QUEUES.md), [CI](docs/CI.md).
