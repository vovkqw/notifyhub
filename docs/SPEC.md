# NotifyHub — SPEC v1

| Параметр | Значение |
|---|---|
| Сервис | NotifyHub — доставка email и webhook-уведомлений |
| Версия | 1.0, scope frozen |
| Модуль | `github.com/vovkqw/notifyhub` |
| Стек | Go 1.27, gRPC + grpc-gateway, PostgreSQL 17, RabbitMQ 4.1, MailHog, OpenTelemetry + Jaeger, Prometheus + Grafana, Docker Compose |
| Решения | [DECISIONS.md](DECISIONS.md), ADR-1…ADR-8 |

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

UC-7 не имеет HTTP-маршрута replay: наблюдение идёт через `GetNotification`/`GET`, возврат в работу — только через CLI `cmd/replay`.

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
- `Idempotency-Key` обязателен для create: поле `idempotency_key` или HTTP-заголовок. Если заданы оба и различаются — `400`.
- `X-Request-ID` опционален, возвращается в ответе и попадает в лог.
- Ошибки REST — `application/problem+json` с `status`, `detail`, `reason`, `request_id`. gRPC — стандартный code и `ErrorInfo`.
- Время — UTC, `google.protobuf.Timestamp`; `scheduled_at` дальше 30 дней — `400`.
- Пагинация — cursor по `(created_at, id)`; `page_size` 1…100, по умолчанию 20.
- `202` не означает доставку. Статус и попытки — только через `GetNotification`/`GET`.
- `CancelNotification` — best-effort: если провайдер уже получил запрос, отмена не гарантирует отсутствие доставки.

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

Переходы:

- create: `pending`, если `scheduled_at <= now() + 1s`, иначе `scheduled`.
- relay: `scheduled → pending` после publish с confirm.
- worker: `pending`/`retrying` → `delivered`, `failed` или `dead`; transient → `retrying`.
- cancel: `pending`/`scheduled`/`retrying` → `canceled`; терминальный статус → `412`; повторная отмена → `200`.
- replay: `failed`/`dead` → `pending`, `attempts=0`, новая outbox-строка и запись в `replay_audit`.

`failed` — постоянная ошибка на любой попытке. `dead` — только исчерпание 5 попыток. Оба статуса можно вернуть в работу только через replay.

## 8. Потоки

1. **Создание.** Клиент → API → валидация и хеш → одна транзакция PostgreSQL: `notifications` + `idempotency_keys` + `outbox` с `trace_parent` → commit → `202`.
2. **Публикация.** Relay забирает due-строки через `FOR UPDATE SKIP LOCKED`, публикует persistent+mandatory сообщение с publisher confirm, ставит `published_at` и переводит `scheduled → pending`. Ошибка → attempts, backoff, повтор.
3. **Доставка.** Worker берёт сообщение, держит advisory lock по notification ID, проверяет терминальный статус, вызывает SMTP/HTTP, пишет attempt и статус одной транзакцией, делает ack после commit. Transient → TTL retry; permanent → DLQ/`failed`; пятая неудача → DLQ/`dead`.
4. **Наблюдение и replay.** `GetNotification`/`ListNotifications` отдают статус и попытки. `cmd/replay` читает DLQ, проверяет статус `failed`/`dead`, сбрасывает в `pending`, создаёт новую outbox-строку и audit, затем ack.

## 9. Данные и транспорт

| Таблица | Назначение |
|---|---|
| `notifications` | Уведомление, канал, target, payload, статус, `scheduled_at`, `attempts` |
| `notification_attempts` | История попыток: `attempt_no`, outcome, provider status, duration |
| `outbox` | Строки для публикации: `message_id`, payload, `available_at`, `published_at`, claim |
| `idempotency_keys` | Ключ, хеш запроса, notification ID, TTL |
| `webhook_endpoints` | URL, зашифрованный секрет, `enabled` |
| `templates` | Email-шаблоны: slug, subject, body |
| `replay_audit` | Кто и когда вернул уведомление в работу, old/new `message_id` |

| Exchange | Очередь | Назначение |
|---|---|---|
| `notify.delivery` | `notify.delivery.<channel>` | Основная доставка, quorum, DLX, delivery limit |
| `notify.retry` | `notify.retry.<channel>.<delay>` | TTL retry, DLX обратно в delivery |
| `notify.dlx` | `notify.dlq.<channel>` | DLQ на канал, quorum |

Сообщение: JSON `{v, message_id, notification_id, channel, attempt}` и headers `x-message-id`, `x-notification-id`, `x-channel`, `x-attempt`, `traceparent`, `x-last-error`. Публикация persistent, mandatory, с confirm. Ack ручной.

## 10. Гарантии и лимиты

- Доставка at-least-once. Exactly-once внешнему провайдеру не обещается.
- `message_id` — delivery ID: стабилен через retry; email `Message-ID` и `X-NotifyHub-Delivery` используют его. Replay создаёт новый ID осознанно.
- Create идемпотентен 24 часа: тот же ключ и тело → тот же notification; другой хеш → `409`.
- 5 попыток: initial + 4 retry; задержки 5s / 30s / 2m / 10m, настраиваются.
- Webhook: HMAC-SHA256 над `timestamp.body`, timestamp ±5 минут, до 3 редиректов, ответ ≤ 64 КБ, таймаут 10s.
- Webhook SSRF: private, loopback, link-local и metadata заблокированы; `WEBHOOK_ALLOW_PRIVATE` разрешён только при `APP_ENV=dev`.
- Email: строгий `text/template` с `missingkey=error`, стабильный `Message-ID`, без HTML.
- Отмена best-effort; terminal-статусы не перезаписываются.
- Retention: опубликованный outbox — 7 дней, idempotency — 24 часа, replay audit — 90 дней.
- Rate limit: 100 rps / burst 200 на API-ключ, in-memory на инстанс; для нагрузки поднимается через env.

## 11. Проверки v1

- [ ] **UC-1** — `POST /v1/notifications` с email и `Idempotency-Key` → `202`; в PostgreSQL одна `notifications` и одна `outbox` с тем же `notification_id`.
- [ ] **UC-1** — MailHog показывает письмо; тема и тело из шаблона; `Message-ID` равен delivery ID и не меняется на retry.
- [ ] **UC-1** — невалидный email, неизвестный шаблон, payload > 32 КБ → `400`; новых строк в БД нет.
- [ ] **UC-2** — `POST /v1/webhook-endpoints` → `201`; секрет в ответе один раз; в БД только nonce и ciphertext.
- [ ] **UC-2** — receiver получает `X-NotifyHub-Signature`; HMAC над `timestamp.body` сходится; изменённое тело → `400`.
- [ ] **UC-2** — URL на `127.0.0.1`, `10.0.0.0/8`, `169.254.169.254`, `[::1]` отклоняется; `WEBHOOK_ALLOW_PRIVATE` работает только при `APP_ENV=dev`.
- [ ] **UC-3** — `scheduled_at` через 5 минут → `scheduled`; до времени нет publish и доставки; после — `pending`/`delivered`.
- [ ] **UC-3** — `scheduled_at` больше 30 дней → `400`; время в UTC, без сдвига часового пояса.
- [ ] **UC-4** — повтор с тем же ключом и телом → тот же ID; новых строк в `notifications`, `outbox`, `idempotency_keys` нет.
- [ ] **UC-4** — тот же ключ с другим телом → `409 IDEMPOTENCY_CONFLICT`; существующее уведомление не меняется.
- [ ] **UC-5** — `GET /v1/notifications/{id}` → статус и attempts по возрастанию `attempt_no`; запросов к БД не больше двух.
- [ ] **UC-5** — `GET /v1/notifications?page_size=10` на 25 строках → 10/10/5 без дублей; битый `page_token` → `400`.
- [ ] **UC-6** — отмена `pending`/`scheduled` → `canceled`; провайдер не вызывается; повторная отмена → `200`.
- [ ] **UC-6** — отмена `delivered`/`failed`/`dead` → `412 INVALID_STATE`; несуществующий ID → `404`.
- [ ] **UC-7** — receiver отвечает `500` → retry-очередь и `retrying`; после 5 неудач → `dead` и сообщение в DLQ.
- [ ] **UC-7** — `cmd/replay --dry-run` не меняет БД и не теряет DLQ-сообщение; без `--limit` не запускается.
- [ ] **UC-7** — replay `dead` → `pending`, новая outbox-строка, `replay_audit` с old/new `message_id`; доставка проходит.
- [ ] **UC-8** — 101-й endpoint → `429`; disable идемпотентен; старые уведомления получают понятную ошибку, не `404`.
- [ ] **UC-1…8** — `/healthz` 200; `/readyz` 503 при остановленной PostgreSQL; `/metrics` не на публичном порту; `notifications_created_total` и `delivery_attempts_total` растут.
- [ ] **UC-1…8** — один trace в Jaeger от `CreateNotification` до provider; `go test -race ./...`, `make test-integration`, `make e2e` зелёные; 10 одновременных дублей → один вызов провайдера; crash-window описан.

## 12. Допущения

- Один статический API-ключ; ключ длиной не меньше 16 символов.
- Время в UTC, БД — `timestamptz`; `scheduled_at` не дальше 30 дней.
- Email только `text/plain`; шаблоны заполняются seed-миграцией.
- Webhook-endpoint’ы создаются через API; секрет показывается один раз.
- Локальный запуск — Docker Compose; без Kubernetes и внешнего провайдера.
- At-least-once; получатель webhook дедуплицирует по `X-NotifyHub-Delivery`.
- `202` — принято в outbox; отмена best-effort.
- Replay — только CLI, без HTTP-маршрута.
- Rate limit — in-memory на инстанс; для нагрузочного профиля поднимается через env.

## 13. Глоссарий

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

## 14. Решения

Архитектурные решения и альтернативы: [DECISIONS.md](DECISIONS.md), ADR-1…ADR-8.
