# NotifyHub - SPEC v1

| Параметр | Значение |
|---|---|
| Сервис | NotifyHub - доставка email и webhook-уведомлений |
| Версия | 1.0, scope frozen |
| Модуль | `github.com/vovkqw/notifyhub` |
| Стек | Go 1.27, gRPC + grpc-gateway, PostgreSQL 17, RabbitMQ 4.1, MailHog, OpenTelemetry + Jaeger, Prometheus + Grafana, Docker Compose |
| Решения | [DECISIONS.md](DECISIONS.md), ADR-1…ADR-9 |

## 1. Цель

Принимать уведомление по email или webhook, сохранять его в PostgreSQL и брать на себя асинхронную доставку: retry, DLQ, историю попыток, статусы и replay. Клиент получает `202` и ID, дальнейшая судьба уведомления видна через API и метрики.

`202` означает «принято в outbox», а не «отправлено». Доставка асинхронная, at-least-once.

## 2. Аудитория

- Продуктовые команды: отправляют email и webhook, опрашивают статус, отменяют запланированное.
- Операторы: разбирают DLQ, следят за очередями и outbox lag, запускают replay.
- Инженеры: поднимают стек локально, проверяют сценарии отказа, смотрят trace и метрики.

## 3. Границы v1

- Каналы: email и webhook. SMS, push, мессенджеры и вложения не входят.
- Один статический `X-API-Key`; пользователей, ролей и мультитенантности нет.
- Email: `text/plain`, шаблоны в PostgreSQL, seed `welcome` и `password-reset`.
- Webhook: произвольный JSON, endpoint создаётся через API, секрет показывается один раз и хранится зашифрованным.
- Доставка: 5 попыток всего, задержки 5s / 30s / 2m / 10m, TTL-очереди, DLQ, replay через CLI.
- Наблюдаемость: Prometheus-метрики, OTel trace в Jaeger, dashboard Grafana.
- Локальный запуск: Docker Compose; Kubernetes, HA и multi-region не входят.
- Лимиты: payload ≤ 32 КБ, `scheduled_at` ≤ 30 дней вперёд, ≤ 100 webhook-endpoint’ов.

## 4. Сценарии

| ID | Сценарий | gRPC | REST | Успех | Ошибки |
|---|---|---|---|---|---|
| UC-1 | Создать email-уведомление | `CreateNotification` | `POST /v1/notifications` | `202`, ID, `pending` или `scheduled` | `400`, `401`, `409`, `429`, `503` |
| UC-2 | Создать webhook-уведомление | `CreateNotification` | `POST /v1/notifications` | `202`, ID, `pending` или `scheduled` | `400`, `401`, `409`, `412`, `429`, `503` |
| UC-3 | Отложить отправку | `CreateNotification` | `POST /v1/notifications` | `202`, статус `scheduled` | `400`, `401`, `409`, `429`, `503` |
| UC-4 | Повторить create с тем же ключом | `CreateNotification` | `POST /v1/notifications` | `202`, тот же ID; новых строк нет | `409` при другом теле, `400`, `401`, `503` |
| UC-5 | Получить статус, историю и список | `GetNotification`, `ListNotifications` | `GET /v1/notifications/{id}`, `GET /v1/notifications` | `200`, attempts по возрастанию, cursor | `400`, `401`, `404`, `503` |
| UC-6 | Отменить уведомление | `CancelNotification` | `POST /v1/notifications/{id}/cancel` | `200`, статус `canceled` | `401`, `404`, `412`, `503` |
| UC-7 | Retry, DLQ и replay | `GetNotification`; `cmd/replay` | `GET /v1/notifications/{id}`; CLI | `200`; replay переводит в `pending` и создаёт outbox | `401`, `404`, `503`; CLI exit 1 |
| UC-8 | Управлять webhook-endpoint’ами | `CreateWebhookEndpoint`, `ListWebhookEndpoints`, `DisableWebhookEndpoint` | `POST /v1/webhook-endpoints`, `GET /v1/webhook-endpoints`, `POST /v1/webhook-endpoints/{id}/disable` | `201` при создании, `200` при list/disable | `400`, `401`, `404`, `429`, `503` |

UC-7 не имеет HTTP-маршрута replay: наблюдение идёт через `GetNotification`/`GET`, возврат в работу - только через CLI `cmd/replay`.

### Коды ошибок

| HTTP | gRPC | `reason` | Когда |
|---|---|---|---|
| `400` | `InvalidArgument` | `INVALID_ARGUMENT` | Битый email, UUID, cursor, payload, `scheduled_at` |
| `401` | `Unauthenticated` | `UNAUTHENTICATED` | Нет или неверный `X-API-Key` |
| `404` | `NotFound` | `NOT_FOUND` | Нет notification или endpoint |
| `409` | `AlreadyExists` | `IDEMPOTENCY_CONFLICT` | Тот же ключ, другое тело |
| `412` | `FailedPrecondition` | `ENDPOINT_DISABLED`, `INVALID_STATE` | Endpoint выключен или статус не допускает переход |
| `429` | `ResourceExhausted` | `RATE_LIMITED`, `ENDPOINT_LIMIT` | Превышен лимит запросов или 100 endpoint’ов |
| `503` | `Unavailable` | `UNAVAILABLE` | PostgreSQL или зависимость недоступна |

### Общие правила API

- `X-API-Key` обязателен для `/v1/*`; `/healthz` и `/readyz` доступны без ключа.
- `Idempotency-Key` обязателен для create: поле `idempotency_key` или HTTP-заголовок. Если заданы оба и различаются - `400`.
- `X-Request-ID` опционален, возвращается в ответе и попадает в лог.
- Ошибки REST - `application/problem+json` с `status`, `detail`, `reason`, `request_id`. gRPC - стандартный code и `ErrorInfo`.
- Время - UTC, `google.protobuf.Timestamp`; `scheduled_at` дальше 30 дней - `400`.
- Пагинация - cursor по `(created_at, id)`; `page_size` 1…100, по умолчанию 20.
- `202` не означает доставку. Статус и попытки - только через `GetNotification`/`GET`.
- `CancelNotification` - best-effort: если провайдер уже получил запрос, отмена не гарантирует отсутствие доставки.

## 5. Scope

| Функция | Приоритет | Смысл |
|---|---|---|
| Email через SMTP | MUST | основной канал, MailHog локально |
| Webhook с HMAC | MUST | основной канал, подпись и SSRF-защита |
| Create / Get / List / Cancel | MUST | публичный API v1 |
| Idempotency-Key | MUST | повтор create не создаёт дубль |
| Отложенная отправка | MUST | `scheduled_at` и статус `scheduled` |
| Retry, DLQ, replay | MUST | доставка после временных и постоянных ошибок |
| Webhook-endpoint’ы | MUST | create / list / disable, секрет один раз |
| Один API-ключ | MUST | минимальная авторизация v1 |
| PostgreSQL + outbox | MUST | истина и атомарное принятие |
| RabbitMQ quorum + TTL retry | MUST | транспорт, задержки, DLQ |
| Docker Compose | MUST | локальный запуск одной командой |
| Prometheus-метрики | MUST | видимость API, outbox, worker, очередей |
| OTel trace | MUST | один trace через outbox и RabbitMQ |
| Integration и e2e тесты | MUST | транзакции, TTL, DLQ, replay |
| CI: lint, unit, build | MUST | обязательная проверка push/PR |
| Grafana dashboard и алерты | SHOULD | эксплуатационный экран; не блокирует доставку |
| Rate limit | SHOULD | in-memory на инстанс, настраивается |
| Нагрузочный тест | COULD | цифры с командами и оговорками |
| Demo webhook receiver | COULD | локальная проверка подписи |
| gRPC reflection | COULD | только dev |
| OpenAPI | COULD | генерация из proto, не отдельный контракт |

## 6. Out of scope

- SMS, push, Telegram, Slack и другие каналы.
- Вложения, HTML-редактор, версионирование шаблонов.
- Inbound email и парсинг ответов провайдера.
- UI, кроме RabbitMQ Management UI, Grafana и Jaeger.
- OAuth, пользователи, роли, мультитенантность.
- Биллинг, денежные квоты и тарифы.
- Kubernetes, Helm, HPA, multi-region и HA.
- Exactly-once доставка внешнему провайдеру.
- Гарантия порядка сообщений между уведомлениями.
- Глобальный распределённый rate limit между инстансами.
- Несколько API-ключей и управление ими.
- Обновление и удаление webhook-endpoint’ов; только create, list, disable.
- Провайдеры кроме SMTP и HTTP webhook.
- Payload больше 32 КБ, `scheduled_at` больше 30 дней, больше 100 endpoint’ов.
- Redis, второй брокер, кэш и read-реплики.
- GDPR-экспорт, архивирование payload и юридическое хранение.
- Админ-панель и replay через HTTP API.

## 7. Статусы

| Статус | Значение | Терминальный |
|---|---|---|
| `pending` | Принято, ждёт публикации или доставки | нет |
| `scheduled` | Ждёт `scheduled_at` | нет |
| `retrying` | Временная ошибка, ждёт следующую попытку | нет |
| `delivered` | Провайдер принял сообщение | да |
| `failed` | Постоянная ошибка, retry не поможет | да |
| `dead` | Исчерпаны 5 попыток, сообщение в DLQ | да |
| `canceled` | Отменено клиентом | да |

| Из | В | Кто | Условие |
|---|---|---|---|
| - | `pending` | API | `scheduled_at <= now() + 1s` |
| - | `scheduled` | API | `scheduled_at > now() + 1s` |
| `scheduled` | `pending` | relay | outbox-событие опубликовано с confirm |
| `pending` / `scheduled` | `retrying` | worker | transient error, попытка < 5 |
| `retrying` | `retrying` | worker | transient error, попытка < 5 |
| `pending` / `scheduled` / `retrying` | `delivered` | worker | провайдер принял сообщение |
| `pending` / `scheduled` / `retrying` | `failed` | worker | permanent error |
| `pending` / `scheduled` / `retrying` | `dead` | worker | пятая попытка неуспешна |
| `pending` / `scheduled` / `retrying` | `canceled` | API | запрос отмены |
| `failed` / `dead` | `pending` | replay | операторский replay |

`failed` - постоянная ошибка на любой попытке. `dead` - только исчерпание 5 попыток. Оба статуса можно вернуть в работу только через replay. Worker допускает `scheduled` как due: сообщение могло оказаться в очереди до обновления статуса relay-ом. Переходов «из любого в любое» нет: каждый UPDATE содержит `WHERE status IN (...)` и проверяет `RowsAffected`.

## 8. Архитектура и потоки

### Компоненты

```mermaid
flowchart LR
  C[Client] --> API[cmd/api<br/>gRPC + REST]
  API --> PG[(PostgreSQL)]
  RELAY[cmd/outbox] --> PG
  RELAY --> MQ[(RabbitMQ)]
  MQ --> W[cmd/worker]
  W --> SMTP[SMTP / MailHog]
  W --> WH[Webhook receiver]
  W --> PG
  W --> MQ
  CLI[cmd/replay] --> MQ
  CLI --> PG
  API --> OBS[Prometheus / Jaeger]
  RELAY --> OBS
  W --> OBS
  GRAF[Grafana] --> OBS
```

### Создание

```mermaid
sequenceDiagram
  participant C as Client
  participant A as API
  participant DB as PostgreSQL
  C->>A: CreateNotification
  A->>A: validate + canonical hash
  A->>DB: BEGIN
  A->>DB: INSERT notifications
  A->>DB: INSERT idempotency_keys
  A->>DB: INSERT outbox (trace_parent)
  A->>DB: COMMIT
  A-->>C: 202 + notification
```

### Публикация outbox

```mermaid
sequenceDiagram
  participant R as outbox relay
  participant DB as PostgreSQL
  participant MQ as RabbitMQ
  R->>DB: claim due outbox (FOR UPDATE SKIP LOCKED)
  R->>MQ: publish persistent + mandatory
  MQ-->>R: publisher confirm
  R->>DB: published_at
  R->>DB: status pending
```

### Доставка и retry

```mermaid
sequenceDiagram
  participant MQ as RabbitMQ
  participant W as worker
  participant DB as PostgreSQL
  participant P as provider
  participant R as outbox relay
  MQ->>W: delivery
  W->>DB: advisory lock + load
  W->>P: SMTP / HTTP
  alt success
    W->>DB: attempt + delivered
    W->>MQ: ack
  else transient
    W->>DB: attempt + retrying + outbox(retry)
    W->>MQ: ack
  else permanent / exhausted
    W->>DB: attempt + failed/dead + outbox(dlq)
    W->>MQ: ack
  end
  R->>DB: claim outbox
  R->>MQ: publish retry / DLQ
```

### Структура

```text
cmd/
  api/                 gRPC + HTTP gateway + health + metrics
  outbox/              публикация outbox в RabbitMQ
  worker/              consumer email/webhook + retry + DLQ
  replay/              операторский replay DLQ
  migrate/             goose + embedded migrations
internal/
  api/                 handlers, interceptors, gateway, errors
  config/              env, валидация, секреты
  observability/       slog, OTel, Prometheus
  notification/        домен, статусы, валидация, сервис
  store/               sqlc-запросы и транзакции
  storage/postgres/    репозитории
  broker/              connection, publisher, consumer, topology, reconnect
  outbox/              relay, claim, janitor
  worker/              deliver, classify, retry, attempts
  provider/email/      SMTP
  provider/webhook/    HTTP + HMAC
  webhook/             SSRF guard и safe dialer
  secretbox/           AES-256-GCM
  template/            строгий рендер
  version/             версия сборки
proto/notify/v1/       контракт
third_party/proto/     google/api и buf/validate
gen/notify/v1/         generated Go (коммитится после генерации)
migrations/            SQL-миграции
deploy/                compose, RabbitMQ, Prometheus, Grafana
tools/webhook-receiver/ демо-приёмник
scripts/               e2e, load
bench/                 результаты
docs/                  SPEC, DECISIONS, RUNBOOK
```

### Потоки

1. **Создание.** Клиент → API → валидация и хеш → одна транзакция PostgreSQL: `notifications` + `idempotency_keys` + `outbox` с `trace_parent` → commit → `202`.
2. **Публикация.** Relay забирает due-строки через `FOR UPDATE SKIP LOCKED`, выбирает exchange по `event_type` (`delivery`, `retry`, `dlq`), публикует persistent+mandatory сообщение с publisher confirm, ставит `published_at`. Для `delivery` переводит `scheduled → pending`. Ошибка → attempts, backoff, повтор.
3. **Доставка.** Worker берёт сообщение, держит advisory lock по notification ID, проверяет терминальный статус, вызывает SMTP/HTTP, пишет attempt, статус и outbox-событие `retry`/`dlq` одной транзакцией, делает ack после commit. Relay публикует retry/DLQ. Transient → TTL retry; permanent → DLQ/`failed`; пятая неудача → DLQ/`dead`.
4. **Наблюдение и replay.** `GetNotification`/`ListNotifications` отдают статус и попытки. `cmd/replay` читает DLQ, проверяет статус `failed`/`dead`, сбрасывает в `pending`, создаёт новую outbox-строку и audit, затем ack.

## 9. Отказы

| Поток | Отказ | Поведение | Что видно |
|---|---|---|---|
| Создание | PostgreSQL недоступен до commit | API возвращает `503`; транзакция не создаёт строк; клиент повторяет с тем же ключом | Ошибка `UNAVAILABLE`, в БД нет notification |
| Создание | API упал после commit до ответа | Клиент повторяет запрос; idempotency возвращает тот же ID | Тот же notification, без новых строк |
| Публикация | RabbitMQ недоступен | Outbox-строки остаются неопубликованными, attempts и backoff растут; relay переподключается | `202` уже отдан; растёт outbox lag |
| Публикация | Relay упал после publish до `published_at` | После reclaim сообщение публикуется повторно; worker проверяет статус и advisory lock | Дубль в очереди; доставка дедуплицируется по статусу, crash-window остаётся |
| Доставка | Провайдер вернул timeout или 5xx | Attempt + `retrying` + outbox(`retry`) в одной транзакции; исходное сообщение ack; relay публикует retry | Статус `retrying`, retry-очередь |
| Доставка | Permanent error или пятая неудача | Attempt + `failed`/`dead` + outbox(`dlq`) в одной транзакции; исходное сообщение ack; relay публикует DLQ | Статус `failed`/`dead`, сообщение в DLQ |
| Доставка | Worker упал после отправки до commit | Сообщение redelivered; статус ещё `pending`/`retrying`; возможен повторный вызов | Дубль с тем же delivery ID; нужен дедуп получателя |
| Доставка | Worker упал после commit до ack | Outbox-событие `retry`/`dlq` уже сохранено; исходное сообщение вернётся; relay опубликует событие | Статус и событие в БД; повторный вызов возможен |
| Доставка | PostgreSQL недоступен после ответа провайдера | Attempt и статус не сохранены; unacked вернётся; worker перезапускается с backoff | Возможен повторный вызов; статус не подтверждён |
| Публикация | Relay недоступен после commit retry/DLQ | Outbox-событие ждёт; статус уже `retrying`/`failed`/`dead`; relay опубликует после восстановления | Outbox lag; retry/DLQ появится позже |
| Публикация | Relay упал после publish retry/DLQ до `published_at` | После reclaim событие публикуется повторно; consumer проверяет attempt/status | Возможен дубль retry/DLQ; доставка дедуплицируется |
| Публикация | DLQ заполнена (`reject-publish`) | Relay получает nack; событие остаётся в outbox с backoff; статус `dead`, но replay ждёт | DLQ не принимает, outbox lag и алерт |
| Replay | PostgreSQL недоступен | DLQ-сообщение не ack, остаётся в очереди; повтор после восстановления | DLQ не теряется |
| Replay | Replay упал после commit до ack | DLQ-сообщение вернётся; статус уже `pending`, повторный replay его пропустит | Одна новая outbox-строка, без дубля |

## 10. Данные и транспорт

| Таблица | Назначение |
|---|---|
| `notifications` | Уведомление, канал, target, payload, статус, `scheduled_at`, `attempts` |
| `notification_attempts` | История попыток: `attempt_no`, outcome, provider status, duration |
| `outbox` | События публикации: `id` (ключ), `message_id` (delivery ID), `event_type` (`delivery`/`retry`/`dlq`), payload, `available_at`, `published_at`, claim |
| `idempotency_keys` | Ключ, хеш запроса, notification ID, TTL |
| `webhook_endpoints` | URL, зашифрованный секрет, `enabled` |
| `templates` | Email-шаблоны: slug, subject, body |
| `replay_audit` | Кто и когда вернул уведомление в работу, old/new `message_id` |

| Exchange | Очередь | `event_type` | Routing key |
|---|---|---|---|
| `notify.delivery` | `notify.delivery.<channel>` | `delivery` | `<channel>` |
| `notify.retry` | `notify.retry.<channel>.<delay>` | `retry` | `retry.<channel>.<delay>` |
| `notify.dlx` | `notify.dlq.<channel>` | `dlq` | `<channel>` |

`outbox.id` - ключ события; `outbox.message_id` - delivery ID, повторяется в событиях retry/DLQ и не имеет unique. API генерирует `message_id` до INSERT и кладёт его в payload; retry/DLQ переиспользуют его. Relay выбирает exchange по `event_type`.

Сообщение: JSON `{v, message_id, notification_id, channel, attempt, delay}` и headers `x-message-id`, `x-notification-id`, `x-channel`, `x-attempt`, `traceparent`, `x-last-error`. Публикация persistent, mandatory, с confirm. Ack ручной.

## 11. Гарантии и лимиты

- Доставка at-least-once. Exactly-once внешнему провайдеру не обещается.
- `message_id` - delivery ID: стабилен через retry; email `Message-ID` и `X-NotifyHub-Delivery` используют его. Replay создаёт новый ID осознанно.
- Retry и DLQ планируются через outbox: attempt, статус и событие пишутся одной транзакцией; ack - после commit; публикует relay.
- Create идемпотентен 24 часа: тот же ключ и тело → тот же notification; другой хеш → `409`.
- 5 попыток: initial + 4 retry; задержки 5s / 30s / 2m / 10m, настраиваются.
- Webhook: HMAC-SHA256 над `timestamp.body`, timestamp ±5 минут, до 3 редиректов, ответ ≤ 64 КБ, таймаут 10s.
- Webhook SSRF: private, loopback, link-local и metadata заблокированы; `WEBHOOK_ALLOW_PRIVATE` разрешён только при `APP_ENV=dev`.
- Email: строгий `text/template` с `missingkey=error`, стабильный `Message-ID`, без HTML.
- Отмена best-effort; terminal-статусы не перезаписываются.
- Retention: опубликованный outbox - 7 дней, idempotency - 24 часа, replay audit - 90 дней.
- Rate limit: 100 rps / burst 200 на API-ключ, in-memory на инстанс; для нагрузки поднимается через env.

## 12. NFR

Цели локального стенда, не обещания. Цифры фиксируются в `bench/` после замера; до замера в README их нет.

| Параметр | Цель | Как проверяем |
|---|---|---|
| Create API | p95 ≤ 150 мс при 100 rps на Docker Desktop | `ghz`, Grafana |
| Publish outbox | p95 ≤ 2 с от commit до confirm | метрика `outbox_publish_duration` |
| Первая доставка | ≤ 5 с после publish без задержки провайдера | trace и метрика |
| Retry | 5s / 30s / 2m / 10m по конфигу | интеграционный тест с короткими задержками |
| Долговечность | принятое уведомление переживает рестарт API, worker и RabbitMQ | e2e с рестартом |
| Ограничения | body 1 МБ, payload 32 КБ, `scheduled_at` 30 дней, 100 endpoint’ов | валидация и тесты |
| Shutdown | SIGTERM за ≤ 15 с | e2e |
| Наблюдаемость | один trace на уведомление; метрики API, outbox, worker, очередей | Jaeger, Prometheus |
| Безопасность | API key, SSRF guard, AES-GCM, без секретов и payload в логах | тесты и `gitleaks` |
| Доступность | локальный Docker Compose; HA и SLA не входят | вне scope |

## 13. Библиотеки

Версии фиксируются в `go.mod`, `go.sum` и tool-конфиге; `latest` не используется.

| Компонент | Версия | Зачем | Альтернатива | Почему не она |
|---|---|---|---|---|
| Go | 1.27.0 | язык и runtime | нет | - |
| `google.golang.org/grpc` | v1.85.0 | gRPC server/client | connect-go | нужен grpc-gateway и protovalidate |
| `grpc-gateway/v2` | v2.34.0 | REST из proto | ручной REST | два контракта расходятся |
| `buf.build/go/protovalidate` | v1.4.1 | валидация из proto | protoc-gen-validate | CEL и единый Buf |
| `google.golang.org/protobuf` | v1.36.12 | generated types | gogo/protobuf | устаревшая экосистема |
| `pgx/v5` | v5.13.0 | PostgreSQL | database/sql + lib/pq | pgx types, pool, COPY |
| `amqp091-go` | v1.17.0 | AMQP 0-9-1 | AMQP 1.0 | RabbitMQ 4.1 и confirms проще |
| `go-mail` | v0.8.2 | SMTP/MIME/TLS | net/smtp | ручной MIME и TLS |
| `goose/v3` | v3.30.2 | миграции | golang-migrate | embed.FS и простые команды |
| `prometheus/client_golang` | v1.25.0 | метрики | OTel metrics only | Prometheus и Grafana уже в стеке |
| `go.opentelemetry.io/otel` | v1.48.0 | trace | vendor SDK | OTLP и Jaeger без привязки |
| `otelgrpc` | v0.73.0 | gRPC-спаны | ручные interceptors | стандартные атрибуты |
| `testcontainers-go` | v0.45.0 | integration | compose в тестах | изоляция и чистые контейнеры |
| `testify` | v1.12.1 | assertions | stdlib | короче табличные тесты |
| `google/uuid` | v1.6.0 | UUID | satori/go.uuid | поддерживается |
| `golang.org/x/time` | v0.16.0 | rate limit | свой bucket | стандартный limiter |
| `buf` | v1.47.2 | lint/build proto | protoc | proto-first и lint |
| `sqlc` | v1.30.0 | typed SQL | sqlx | проверка запросов на генерации |
| `protoc-gen-go` | v1.36.12 | Go types | нет | - |
| `protoc-gen-go-grpc` | v1.6.2 | gRPC stubs | нет | - |
| `protoc-gen-grpc-gateway` | v2.34.0 | REST gateway | нет | - |
| `protoc-gen-openapiv2` | v2.34.0 | OpenAPI | нет | - |
| `golangci-lint` | v2.16.0 | lint | vet + staticcheck | один конфиг и CI |
| `ghz` | v0.121.0 | нагрузка gRPC | свой loadgen | готовые p50/p95/p99 |
| `grpcurl` | v1.9.4 | health/reflection | REST curl | проверка gRPC-контракта |

## 14. Проверки v1

- [ ] **UC-1** - `POST /v1/notifications` с email и `Idempotency-Key` → `202`; в PostgreSQL одна `notifications` и одна `outbox` с тем же `notification_id`.
- [ ] **UC-1** - MailHog показывает письмо; тема и тело из шаблона; `Message-ID` равен delivery ID и не меняется на retry.
- [ ] **UC-1** - невалидный email, неизвестный шаблон, payload > 32 КБ → `400`; новых строк в БД нет.
- [ ] **UC-2** - `POST /v1/webhook-endpoints` → `201`; секрет в ответе один раз; в БД только nonce и ciphertext.
- [ ] **UC-2** - receiver получает `X-NotifyHub-Signature`; HMAC над `timestamp.body` сходится; изменённое тело → `400`.
- [ ] **UC-2** - URL на `127.0.0.1`, `10.0.0.0/8`, `169.254.169.254`, `[::1]` отклоняется; `WEBHOOK_ALLOW_PRIVATE` работает только при `APP_ENV=dev`.
- [ ] **UC-3** - `scheduled_at` через 5 минут → `scheduled`; до времени нет publish и доставки; после - `pending`/`delivered`.
- [ ] **UC-3** - `scheduled_at` больше 30 дней → `400`; время в UTC, без сдвига часового пояса.
- [ ] **UC-4** - повтор с тем же ключом и телом → тот же ID; новых строк в `notifications`, `outbox`, `idempotency_keys` нет.
- [ ] **UC-4** - тот же ключ с другим телом → `409 IDEMPOTENCY_CONFLICT`; существующее уведомление не меняется.
- [ ] **UC-5** - `GET /v1/notifications/{id}` → статус и attempts по возрастанию `attempt_no`; запросов к БД не больше двух.
- [ ] **UC-5** - `GET /v1/notifications?page_size=10` на 25 строках → 10/10/5 без дублей; битый `page_token` → `400`.
- [ ] **UC-6** - отмена `pending`/`scheduled` → `canceled`; провайдер не вызывается; повторная отмена → `200`.
- [ ] **UC-6** - отмена `delivered`/`failed`/`dead` → `412 INVALID_STATE`; несуществующий ID → `404`.
- [ ] **UC-7** - receiver отвечает `500` → `retrying`, retry-событие в outbox; после рестарта worker relay публикует его в TTL-очередь; после 5 неудач → `dead` и DLQ.
- [ ] **UC-7** - `cmd/replay --dry-run` не меняет БД и не теряет DLQ-сообщение; без `--limit` не запускается.
- [ ] **UC-7** - replay `dead` → `pending`, новая outbox-строка, `replay_audit` с old/new `message_id`; доставка проходит.
- [ ] **UC-8** - 101-й endpoint → `429`; disable идемпотентен; старые уведомления получают понятную ошибку, не `404`.
- [ ] **UC-1…8** - `/healthz` 200; `/readyz` 503 при остановленной PostgreSQL; `/metrics` не на публичном порту; `notifyhub_notifications_created_total` и `notifyhub_delivery_attempts_total` растут.
- [ ] **UC-1…8** - Grafana отдаёт провижиненный dashboard `NotifyHub Overview`; шесть alert rules проходят `promtool check rules`; остановка worker даёт `NotifyHubNoConsumers`, сообщение в DLQ - `NotifyHubDLQNotEmpty`, задержка outbox - `NotifyHubOutboxLag`.
- [ ] **UC-1…8** - один trace в Jaeger от `CreateNotification` до provider; `go test -race ./...`, `make test-integration`, `make e2e` зелёные; 10 одновременных дублей → один вызов провайдера; crash-window описан.

## 15. Допущения

- Один статический API-ключ; ключ длиной не меньше 16 символов.
- Время в UTC, БД - `timestamptz`; `scheduled_at` не дальше 30 дней.
- Email только `text/plain`; шаблоны заполняются seed-миграцией.
- Webhook-endpoint’ы создаются через API; секрет показывается один раз.
- Локальный запуск - Docker Compose; без Kubernetes и внешнего провайдера.
- At-least-once; получатель webhook дедуплицирует по `X-NotifyHub-Delivery`.
- `202` - принято в outbox; отмена best-effort.
- Replay - только CLI, без HTTP-маршрута.
- Rate limit - in-memory на инстанс; для нагрузочного профиля поднимается через env.

## 16. Глоссарий

| Термин | Значение |
|---|---|
| Notification | Логическое уведомление с ID и статусом |
| Delivery attempt | Одна попытка вызова провайдера; строка в `notification_attempts` |
| Outbox | Таблица событий, которые relay публикует в RabbitMQ |
| Retry queue | TTL-очередь, возвращающая сообщение в delivery через DLX |
| DLQ | Очередь сообщений, которые не удалось доставить |
| Replay | CLI-команда возврата `failed`/`dead` в `pending` с новой outbox-строкой |
| Endpoint | Webhook-получатель: URL, секрет, флаг `enabled` |
| Idempotency key | Клиентский ключ и хеш запроса для защиты create от дублей |
| Delivery ID | `outbox.message_id`; стабилен через retry, новый при replay |
| Traceparent | W3C-контекст, сохранённый в outbox и переданный в AMQP headers |

## 17. Решения

Архитектурные решения и альтернативы: [DECISIONS.md](DECISIONS.md), ADR-1…ADR-9.
