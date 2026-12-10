# Webhook-провайдер и демо-приёмник

## Запрос

`internal/provider/webhook` отправляет `POST` с `Content-Type: application/json`. Заголовки:

| Header | Значение |
|---|---|
| `X-NotifyHub-Delivery` | delivery ID, стабилен между retry |
| `X-NotifyHub-Timestamp` | Unix seconds |
| `X-NotifyHub-Signature` | `v1=<hex HMAC-SHA256>` |
| `X-NotifyHub-Attempt` | номер попытки |

Подпись считается над `timestamp + "." + body` с секретом endpoint'а. Получатель обязан проверить её через `hmac.Equal`; сравнение строк через `==` не используется.

Timestamp принимается только в окне ±5 минут. `X-NotifyHub-Delivery` - delivery ID, тот же `message_id` из outbox. Он не меняется между retry, поэтому получатель может дедуплицировать доставку по этому заголовку.

## HTTP-политика

- Общий таймаут клиента 10 секунд; контекст отправки может быть короче.
- Тело ответа читается не более 64 КиБ и всегда закрывается.
- Текст ошибки в `ProviderError.Message` обрезается до 1 КиБ.
- Редиректы: не более 3, только same-host и только с сохранением POST (307/308). Cross-host или смена метода считаются ошибкой `ErrRedirect`; v1 не следует за такими редиректами.
- Секрет, подпись и тело не попадают в логи; логируются `endpoint_id`, `notification_id`, `message_id`, `attempt`, `provider_status`, `duration_ms`.

## SSRF-защита

`internal/webhook` проверяет URL без DNS-запросов, блокирует literal-адреса из private/loopback/link-local/metadata диапазонов и запрещает userinfo. `CreateWebhookEndpoint` возвращает `400 INVALID_ARGUMENT` для такого URL.

При отправке safe dialer резолвит хост заново на каждом соединении, фильтрует все полученные IP по CIDR и передаёт dialer-у только разрешённый IP. Поэтому DNS rebinding после проверки не проходит. IPv4-mapped IPv6 (`::ffff:127.0.0.1` и подобные) проверяется как IPv4.

`http.Transport` создаётся без прокси (`Proxy: nil`), не наследует `http.DefaultTransport` и использует `DialContext` guard-а. Каждый redirect проходит тот же dialer; cross-host redirect запрещён на уровне provider.

Заблокированные IPv4: `0.0.0.0/8`, `10.0.0.0/8`, `100.64.0.0/10`, `127.0.0.0/8`, `169.254.0.0/16`, `172.16.0.0/12`, `192.0.0.0/24`, `192.0.2.0/24`, `192.168.0.0/16`, `198.18.0.0/15`, `198.51.100.0/24`, `203.0.113.0/24`, `224.0.0.0/4`, `240.0.0.0/4`.

Заблокированные IPv6: `::/128`, `::1/128`, `::ffff:0:0/96`, `64:ff9b::/96`, `100::/64`, `2001:db8::/32`, `fc00::/7`, `fe80::/10`, `ff00::/8`.

`WEBHOOK_ALLOW_PRIVATE=true` разрешает такие адреса только при `APP_ENV=dev`; при старте пишется warning. Это режим для локального receiver и demo, не для production. Ошибка `ErrBlockedAddress` классифицируется как permanent.

## Классификация ответов

| Ответ | Класс |
|---|---|
| `2xx` | success |
| `408`, `425`, `429`, `5xx` | transient |
| остальные `4xx`, `3xx`, прочие | permanent |
| timeout, DNS, connection refused | transient |
| невалидный URL/секрет/Message-ID/тело, redirect error | permanent |

Ошибка представлена `ProviderError{Class, StatusCode, Message, Cause}`; при сетевой ошибке `StatusCode=0`. `ClassifyStatus` и `ClassifyError` фиксируют таблицу для worker.

## Трассировка

Вызов провайдера создаёт client-спан `provider.webhook`, дочерний к `worker.deliver`. Атрибуты спана содержат только `http.request.method`, `server.address`, `server.port` и `http.response.status_code`. Спан намеренно не содержит path и query URL, тело, payload, секрет, подпись и заголовки запроса. При ошибке спан получает статус Error с очищенным сообщением только из класса и HTTP-статуса; PII в телеметрию не включаются.

## Демо-приёмник

`tools/webhook-receiver` проверяет подпись и timestamp, логирует только метаданные и отвечает заданным статусом:

| Env | Значение |
|---|---|
| `PORT` | порт, по умолчанию `8088` |
| `SECRET` | секрет endpoint'а, обязателен |
| `STATUS` | статус успешного ответа, по умолчанию `200` |
| `DELAY` | задержка ответа, например `2s` |
| `DEDUP` | дедупликация по `X-NotifyHub-Delivery`, по умолчанию `true` |

Приёмник дедуплицирует подписанные запросы по `X-NotifyHub-Delivery` после проверки подписи и timestamp. Хранится in-memory map, где ключ - delivery ID, значение - последний сконфигурированный `STATUS`; TTL 1 час, максимум 10000 записей, при переполнении вытесняется самая старая. Повтор с тем же delivery ID сразу возвращает `200` без задержки и обработки, даже если первый ответ был `4xx`/`5xx`. `DEDUP=false` отключает кеш, это нужно для e2e-сценариев, где каждый retry должен снова получить заданный `STATUS`. В логи попадают только метаданные; тело, секрет и подпись не логируются.

Секрет берётся из ответа `CreateWebhookEndpoint` и передаётся receiver-у через окружение. Для локальной проверки можно запустить бинарник напрямую:

```sh
go run ./tools/webhook-receiver
```

В Compose приёмник вынесен в профиль `demo` и не входит в основной стек:

```sh
WEBHOOK_RECEIVER_SECRET=<secret> docker compose --env-file .env -f deploy/docker-compose.yml --profile demo up -d webhook-receiver
```

Приёмник доступен на `http://localhost:8090`, внутри Compose - на `http://webhook-receiver:8088`. В dev для endpoint на этот адрес нужен `WEBHOOK_ALLOW_PRIVATE=true`.

## Проверки

```sh
go test -race ./internal/provider/webhook/...
go test -race ./tools/webhook-receiver/...
```

Тесты покрывают подпись и tamper, timestamp, headers, 2xx/4xx/5xx, 429, redirect limit/cross-host/method change, timeout, лимит ответа, receiver 200/400/500, дедупликацию по delivery ID, задержку и отсутствие секрета в логах.
