# NotifyHub - SPEC v1

| Параметр | Значение |
|---|---|
| Сервис | Асинхронная доставка email и webhook-уведомлений |
| Версия | 1.0 |
| Модуль | `github.com/vovkqw/notifyhub` |
| Стек | Go 1.27, gRPC + grpc-gateway, PostgreSQL 17, RabbitMQ 4.1, MailHog, OTel + Jaeger, Prometheus + Grafana, Docker Compose |
| Решения | [DECISIONS.md](DECISIONS.md), ADR-1…ADR-8 |

## 1. Границы

`POST /v1/notifications` принимает уведомление и возвращает `202 Accepted` с ID.
`202` означает «сохранено в outbox», а не «доставлено». Доставка асинхронная,
at-least-once. SMS, push, вложения, пользователи, роли и мультитенантность не
входят в v1.

## 2. Контракт API

| gRPC | REST | Назначение |
|---|---|---|
| `CreateNotification` | `POST /v1/notifications` | Создать email/webhook |
| `GetNotification` | `GET /v1/notifications/{id}` | Статус + attempts |
| `ListNotifications` | `GET /v1/notifications` | Cursor-список |
| `CancelNotification` | `POST /v1/notifications/{id}/cancel` | Отменить |
| `CreateWebhookEndpoint` | `POST /v1/webhook-endpoints` | URL + секрет |
| `ListWebhookEndpoints` | `GET /v1/webhook-endpoints` | Список без секретов |
| `DisableWebhookEndpoint` | `POST /v1/webhook-endpoints/{id}/disable` | Выключить |

Бизнес-запросы требуют `X-API-Key`. Create требует `Idempotency-Key` (или
`idempotency_key` в теле). REST ошибки: `application/problem+json` с `status`,
`detail`, `reason`, `request_id`; ответ содержит `X-Request-ID`.

Лимиты: payload ≤ 32 КБ, email/шаблон непустые, `scheduled_at` ≤ 30 дней,
`Idempotency-Key` 8…128, `page_size` 1…100 (0 = 20), ≤ 100 endpoints.

## 3. Create и идемпотентность

Create одной транзакцией создаёт `notifications`, `idempotency_keys` и
`outbox(delivery)`. Ключ идемпотентности хранит SHA-256 канонического JSON:
`channel`, `target`, `template`, `data`, `scheduled_at` (UTC, микросекунды).

- Тот же ключ + тот же запрос → тот же notification ID, новых строк нет.
- Тот же ключ + другой запрос → `409 IDEMPOTENCY_CONFLICT`.
- Срок ключа - `IDEMPOTENCY_TTL`, по умолчанию 24 часа.

Email target: `{email:{address}, template, data}`. Webhook target:
`{webhook_endpoint_id, data}`; template для webhook должен быть пустым.

## 4. Модель данных

| Таблица | Роль |
|---|---|
| `notifications` | Уведомление, статус, target, payload, attempts, timestamps |
| `notification_attempts` | История попыток, provider status, error, duration |
| `idempotency_keys` | Ключ, SHA-256 запроса, notification ID, expiry |
| `outbox` | Событие публикации, delivery ID, payload, claim, attempts |
| `webhook_endpoints` | URL, зашифрованный секрет, enabled |
| `templates` | seed-шаблоны `welcome`, `password-reset` |
| `replay_audit` | Кто, когда и почему вернул уведомление в работу |

`outbox.message_id` - стабильный delivery ID; retry и DLQ сохраняют его.
Replay создаёт новый delivery ID.

## 5. Статусы и переходы

| Из | В | Кто | Условие |
|---|---|---|---|
| - | `pending` | API | `scheduled_at <= now + 1s` |
| - | `scheduled` | API | `scheduled_at > now + 1s` |
| `scheduled` | `pending` | relay | outbox опубликован с confirm |
| `pending`/`scheduled`/`retrying` | `retrying` | worker | transient error, попытка < 5 |
| `pending`/`scheduled`/`retrying` | `delivered` | worker | provider success |
| `pending`/`scheduled`/`retrying` | `failed` | worker | permanent error |
| `pending`/`scheduled`/`retrying` | `dead` | worker | исчерпаны 5 попыток |
| `pending`/`scheduled`/`retrying` | `canceled` | API | запрос отмены |
| `failed`/`dead` | `pending` | replay | операторский replay |

Терминальные: `delivered`, `failed`, `dead`, `canceled`. SQL-переходы содержат
`WHERE status IN (...)` и проверяют `RowsAffected`; переходов «из любого в
любое» нет.

## 6. Очереди и retry

| Очередь | Назначение |
|---|---|
| `notify.delivery.email` | email delivery |
| `notify.delivery.webhook` | webhook delivery |
| `notify.retry.<channel>.<delay>` | TTL retry, dead-letter в delivery |
| `notify.dlq.<channel>` | постоянные ошибки и исчерпание попыток |

План по умолчанию: `RETRY_DELAYS=5s,30s,2m,10m`; максимум 5 попыток.
Worker сохраняет attempt/status до публикации retry/DLQ, ack - после.
Publisher confirm и persistent messages; очереди quorum.

Классификация: SMTP 4xx/5xx, HTTP 408/425/429/5xx, timeout, DNS/socket -
transient; остальные 4xx, SSRF, invalid message/redirect/endpoint/template -
permanent.

## 7. Webhook

Provider отправляет `POST` с `X-NotifyHub-Delivery`, `X-NotifyHub-Timestamp`,
`X-NotifyHub-Signature` (`v1=hex HMAC-SHA256(timestamp.body)`) и
`X-NotifyHub-Attempt`. Timestamp принимается в окне ±5 минут, подпись
сравнивается constant-time. Таймаут 10 секунд; максимум 3 same-host
redirect только с сохранением POST.

SSRF: блокируются private, loopback, link-local, metadata и IPv4-mapped
диапазоны; DNS резолвится заново на каждом dial, cross-host redirect
запрещён. `WEBHOOK_ALLOW_PRIVATE=true` разрешён только для dev-стенда.
Секрет endpoint хранится AES-256-GCM с AAD = endpoint ID.

## 8. Отказы и наблюдаемость

| Отказ | Поведение |
|---|---|
| PostgreSQL недоступна | create возвращает `503`; `/readyz` - `503` |
| RabbitMQ недоступна | API принимает create в outbox; relay переподключается и публикует позже |
| Worker упал | unacked сообщения возвращаются в очередь |
| Provider 5xx | retry с backoff; после лимита - DLQ |
| Provider 4xx/SSRF | `failed` + DLQ |
| Outbox lag | метрика возраста готового события и alert |
| DLQ не пуста | alert и replay через CLI |

Метрики: API/outbox/worker на отдельных портах, Prometheus каждые 5 секунд,
Grafana dashboard, 6 alert rules. Trace проходит API → outbox → AMQP → worker
→ provider; PII в атрибуты не добавляется.

## 9. NFR

- At-least-once; дубли допустимы, потеря подтверждённого сообщения - нет.
- Локальный замер: create 200 rps p99 8.39 ms, worker 2409 attempts/s при
  concurrency 32, outbox 70.86 events/s при глубокой очереди.
- Recovery: RabbitMQ reconnect с backoff 1s…30s; graceful shutdown 15s.
- Безопасность: один API key, HMAC, SSRF guard, AES-GCM, rate limit 100 rps
  burst 200 на инстанс.
- Ресурсы: один инстанс каждого сервиса; HA, multi-region и Kubernetes не входят.
