# Webhook-провайдер и демо-приёмник

## Запрос

`internal/provider/webhook` отправляет `POST` с `Content-Type: application/json`. Заголовки:

| Header | Значение |
|---|---|
| `X-NotifyHub-Delivery` | стабильный `message_id` доставки |
| `X-NotifyHub-Timestamp` | Unix seconds |
| `X-NotifyHub-Signature` | `v1=<hex HMAC-SHA256>` |
| `X-NotifyHub-Attempt` | номер попытки |

Подпись считается над `timestamp + "." + body` с секретом endpoint'а. Получатель обязан проверить её через `hmac.Equal`; сравнение строк через `==` не используется.

Timestamp принимается только в окне ±5 минут. `X-NotifyHub-Delivery` не меняется между retry, поэтому получатель может дедуплицировать доставку.

## HTTP-политика

- Общий таймаут клиента 10 секунд; контекст отправки может быть короче.
- Тело ответа читается не более 64 КиБ и всегда закрывается.
- Текст ошибки в `ProviderError.Message` обрезается до 1 КиБ.
- Редиректы: не более 3, только same-host и только с сохранением POST (307/308). Cross-host или смена метода считаются ошибкой `ErrRedirect`; v1 не следует за такими редиректами.
- `Transport` можно заменить на SSRF-safe dialer этапа 16.
- Секрет, подпись и тело не попадают в логи; логируются `endpoint_id`, `notification_id`, `message_id`, `attempt`, `provider_status`, `duration_ms`.

## Классификация ответов

| Ответ | Класс |
|---|---|
| `2xx` | success |
| `408`, `425`, `429`, `5xx` | transient |
| остальные `4xx`, `3xx`, прочие | permanent |
| timeout, DNS, connection refused | transient |
| невалидный URL/секрет/Message-ID/тело, redirect error | permanent |

Ошибка представлена `ProviderError{Class, StatusCode, Message, Cause}`; при сетевой ошибке `StatusCode=0`. `ClassifyStatus` и `ClassifyError` фиксируют таблицу для worker.

## Демо-приёмник

`tools/webhook-receiver` проверяет подпись и timestamp, логирует только метаданные и отвечает заданным статусом:

| Env | Значение |
|---|---|
| `PORT` | порт, по умолчанию `8088` |
| `SECRET` | секрет endpoint'а, обязателен |
| `STATUS` | статус успешного ответа, по умолчанию `200` |
| `DELAY` | задержка ответа, например `2s` |

Секрет берётся из ответа `CreateWebhookEndpoint` и передаётся receiver-у через окружение. Для локальной проверки можно запустить бинарник напрямую:

```sh
go run ./tools/webhook-receiver
```

В Compose приёмник вынесен в профиль `demo` и не входит в основной стек:

```sh
WEBHOOK_RECEIVER_SECRET=<secret> docker compose --env-file .env -f deploy/docker-compose.yml --profile demo up -d webhook-receiver
```

Приёмник доступен на `http://localhost:8090`, внутри Compose - на `http://webhook-receiver:8088`. В dev для endpoint на этот адрес нужен `WEBHOOK_ALLOW_PRIVATE=true` после этапа SSRF.

## Проверки

```sh
go test -race ./internal/provider/webhook/...
go test -race ./tools/webhook-receiver/...
```

Тесты покрывают подпись и tamper, timestamp, headers, 2xx/4xx/5xx, 429, redirect limit/cross-host/method change, timeout, лимит ответа, receiver 200/400/500, задержку и отсутствие секрета в логах.
