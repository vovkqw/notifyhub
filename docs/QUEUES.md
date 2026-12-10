# Очереди RabbitMQ

## Назначение

Топология RabbitMQ для асинхронной доставки email и webhook. Exchange `notify.delivery` принимает задания на отправку, retry выполняется через TTL-очереди `notify.retry.*`, а недоставленные и poison-сообщения уходят через `notify.dlx` в DLQ. Доставка at-least-once, сообщения persistent.

Канал `<channel>` принимает значения `email` и `webhook`.

## Exchanges

| Exchange | Тип | Durable | Routing keys |
|---|---|---|---|
| `notify.delivery` | `direct` | да | `email`, `webhook` |
| `notify.retry` | `direct` | да | `retry.<channel>.<delay>` |
| `notify.dlx` | `direct` | да | `email`, `webhook` |

## Очереди

### Delivery

| Очередь | Тип | Аргументы |
|---|---|---|
| `notify.delivery.email` | quorum | `x-queue-type=quorum`, `x-dead-letter-exchange=notify.dlx`, `x-dead-letter-routing-key=email`, `x-delivery-limit=20`, `x-max-length=100000`, `x-overflow=reject-publish` |
| `notify.delivery.webhook` | quorum | `x-queue-type=quorum`, `x-dead-letter-exchange=notify.dlx`, `x-dead-letter-routing-key=webhook`, `x-delivery-limit=20`, `x-max-length=100000`, `x-overflow=reject-publish` |

### Retry

По одной очереди на канал и задержку. По умолчанию `RETRY_DELAYS=5s,30s,2m,10m`, поэтому создаются следующие очереди:

| Очередь | Тип | Аргументы |
|---|---|---|
| `notify.retry.email.5s` | quorum | `x-queue-type=quorum`, `x-message-ttl=5000`, `x-dead-letter-exchange=notify.delivery`, `x-dead-letter-routing-key=email` |
| `notify.retry.email.30s` | quorum | `x-queue-type=quorum`, `x-message-ttl=30000`, `x-dead-letter-exchange=notify.delivery`, `x-dead-letter-routing-key=email` |
| `notify.retry.email.2m` | quorum | `x-queue-type=quorum`, `x-message-ttl=120000`, `x-dead-letter-exchange=notify.delivery`, `x-dead-letter-routing-key=email` |
| `notify.retry.email.10m` | quorum | `x-queue-type=quorum`, `x-message-ttl=600000`, `x-dead-letter-exchange=notify.delivery`, `x-dead-letter-routing-key=email` |
| `notify.retry.webhook.5s` | quorum | `x-queue-type=quorum`, `x-message-ttl=5000`, `x-dead-letter-exchange=notify.delivery`, `x-dead-letter-routing-key=webhook` |
| `notify.retry.webhook.30s` | quorum | `x-queue-type=quorum`, `x-message-ttl=30000`, `x-dead-letter-exchange=notify.delivery`, `x-dead-letter-routing-key=webhook` |
| `notify.retry.webhook.2m` | quorum | `x-queue-type=quorum`, `x-message-ttl=120000`, `x-dead-letter-exchange=notify.delivery`, `x-dead-letter-routing-key=webhook` |
| `notify.retry.webhook.10m` | quorum | `x-queue-type=quorum`, `x-message-ttl=600000`, `x-dead-letter-exchange=notify.delivery`, `x-dead-letter-routing-key=webhook` |

### DLQ

| Очередь | Тип | Аргументы |
|---|---|---|
| `notify.dlq.email` | quorum | `x-queue-type=quorum`, `x-max-length=10000`, `x-overflow=reject-publish` |
| `notify.dlq.webhook` | quorum | `x-queue-type=quorum`, `x-max-length=10000`, `x-overflow=reject-publish` |

## Метки задержек

`RETRY_DELAYS` - список длительностей через запятую. Метка задержки формируется из значения `time.Duration`:

- целые часы, минуты, секунды, миллисекунды и микросекунды получают компактную метку: `<число>h`, `<число>m`, `<число>s`, `<число>ms`, `<число>us`;
- остальные значения приводятся к `[a-z0-9_]`: недопустимые символы, включая `:` и пробелы, заменяются на `_`.

Значения по умолчанию:

| Длительность | Метка |
|---|---|
| `5s` | `5s` |
| `30s` | `30s` |
| `2m` | `2m` |
| `10m` | `10m` |

Пример retry-очереди для email с задержкой 2 минуты: `notify.retry.email.2m`.

## Bindings

| Exchange | Очередь | Routing key |
|---|---|---|
| `notify.delivery` | `notify.delivery.email` | `email` |
| `notify.delivery` | `notify.delivery.webhook` | `webhook` |
| `notify.retry` | `notify.retry.email.5s` | `retry.email.5s` |
| `notify.retry` | `notify.retry.email.30s` | `retry.email.30s` |
| `notify.retry` | `notify.retry.email.2m` | `retry.email.2m` |
| `notify.retry` | `notify.retry.email.10m` | `retry.email.10m` |
| `notify.retry` | `notify.retry.webhook.5s` | `retry.webhook.5s` |
| `notify.retry` | `notify.retry.webhook.30s` | `retry.webhook.30s` |
| `notify.retry` | `notify.retry.webhook.2m` | `retry.webhook.2m` |
| `notify.retry` | `notify.retry.webhook.10m` | `retry.webhook.10m` |
| `notify.dlx` | `notify.dlq.email` | `email` |
| `notify.dlx` | `notify.dlq.webhook` | `webhook` |

## Контракт сообщения

Тело - JSON ровно с пятью полями:

```json
{"v":1,"message_id":"<delivery-id>","notification_id":"<notification-id>","channel":"email","attempt":1}
```

`v` всегда равен `1`, `channel` принимает значение `email` или `webhook`.

| Header | Обязательный | Значение |
|---|---|---|
| `x-message-id` | да | delivery ID, совпадает с `message_id` |
| `x-notification-id` | да | notification ID, совпадает с `notification_id` |
| `x-channel` | да | `email` или `webhook` |
| `x-attempt` | да | номер попытки |
| `traceparent` | нет | W3C trace context |
| `x-last-error` | нет | текст последней ошибки |

Публикация выполняется с `delivery_mode=2` (persistent), `mandatory=true` и publisher confirms. Consumer подтверждает сообщение вручную после commit транзакции в PostgreSQL.

## Retry flow

1. При временной ошибке worker одной транзакцией сохраняет attempt, статус `retrying` и событие `outbox(retry)`, затем подтверждает исходное сообщение после commit.
2. Relay публикует persistent-сообщение в `notify.retry` с routing key `retry.<channel>.<delay>` и ждёт publisher confirm.
3. Сообщение лежит в retry-очереди заданное в `x-message-ttl` время в миллисекундах. После истечения TTL RabbitMQ dead-letter'ит его в `notify.delivery` с routing key `<channel>`, и оно возвращается в `notify.delivery.<channel>`.
4. Worker не использует `nack(requeue=true)` для retry, поэтому горячего цикла нет.
5. Poison-сообщение или исчерпание `x-delivery-limit=20` приводят к dead-letter в `notify.dlx` и далее в `notify.dlq.<channel>`.

## DLQ flow

1. Оператор смотрит очередь `notify.dlq.<channel>` в Management UI, Management API или через `rabbitmqctl`.
2. Replay через `cmd/replay` создаёт новую доставку: новый delivery ID, статус `pending` и событие `outbox(delivery)`. Исходное DLQ-сообщение подтверждается только после commit.
3. Повторная публикация старого сообщения в `notify.delivery` не выполняется.

## Publisher и Consumer

Publisher использует отдельный channel в confirm mode и сериализует публикации mutex-ом. Каждая публикация выполняется с `delivery_mode=2` и `mandatory=true`, ждёт `DeferredConfirmation` до 5 секунд и возвращает ошибку при nack, таймауте или `basic.return` для unroutable сообщения. Возвраты сопоставляются по `MessageId`. `Close` закрывает channel в пределах 10 секунд и не закрывает общее соединение.

Consumer открывает отдельный channel на каждый экземпляр, ставит `Qos(prefetch, 0, false)` и использует ручной ack. Handler возвращает `Ack` или `NackDrop`: успех подтверждается `Ack(false)`, poison отклоняется `Nack(false, false)`, retry и DLQ выполняются отдельной публикацией с последующим `Ack`. `Nack(requeue=true)` не используется. `NotifyCancel` и закрытие channel завершают `Run` с ошибкой, чтобы supervisor перезапустил consumer. `Close` ждёт in-flight handler и закрывает channel в пределах 10 секунд.

Логи содержат только `message_id`, `notification_id`, `channel`, `attempt`, `outcome` и `duration_ms`. Тело сообщения и произвольные headers не логируются.

Метрики:

| Метрика | Labels | Смысл |
|---|---|---|
| `broker_publish_total` | `result` | Публикации: `success`, `error`, `unroutable`, `nack`, `timeout` |
| `broker_consume_total` | `result` | Обработка: `ack`, `nack`, `error` |
| `broker_reconnects_total` | - | Переподключения к broker |

## Outbox relay

Relay забирает готовые события через один `UPDATE` с `FOR UPDATE SKIP LOCKED` и lease-полями `claimed_at`/`claimed_by`. Транзакция не удерживается на время публикации: claim фиксируется сразу, а зависшие lease старше 5 минут возвращает janitor.

Публикация идёт в `notify.delivery`, `notify.retry` или `notify.dlx` по `event_type`, с routing key канала и заголовками из payload. `published_at` ставится только после publisher confirm; для события `delivery` той же транзакцией статус уведомления переводится из `scheduled` в `pending`.

Ошибка публикации увеличивает `attempts`, сохраняет `last_error`, очищает lease и переносит `available_at` на `min(2^attempts * 1s, 1m)` плюс jitter до 500 мс. Событие не теряется: следующий проход заберёт его после backoff, падение между publish и update даёт at-least-once дубль.

Janitor запускается раз в минуту под `pg_try_advisory_xact_lock`: снимает зависшие claim, удаляет опубликованные строки старше `RETENTION_OUTBOX` и истёкшие ключи идемпотентности.

Метрики outbox:

| Метрика | Labels | Смысл |
|---|---|---|
| `outbox_pending` | - | Число неопубликованных событий |
| `outbox_oldest_age_seconds` | - | Возраст самой старой готовой к публикации строки |
| `outbox_published_total` | `result` | Публикации: `success`, `error` |

## Декларация

Сервисы вызывают один builder с одинаковым `RETRY_DELAYS` и идемпотентно объявляют exchanges, queues и bindings при старте. Повторная декларация с теми же аргументами завершается успешно.

Если exchange или queue уже существует с другими аргументами, RabbitMQ возвращает `PRECONDITION_FAILED` и закрывает channel. При изменении аргументов нужно менять имя exchange или queue либо версионировать его.

Имена retry-очередей содержат метку задержки, поэтому изменённый набор задержек добавляет новые retry-очереди. Старые очереди остаются, пока их не удалить.

## Локальная проверка

Management API:

```sh
set -a; . ./.env; set +a
curl -s -u "$RABBITMQ_USER:$RABBITMQ_PASSWORD" http://localhost:15672/api/queues/%2F
curl -s -u "$RABBITMQ_USER:$RABBITMQ_PASSWORD" http://localhost:15672/api/bindings/%2F
```

`rabbitmqctl` в контейнере:

```sh
docker exec notifyhub-rabbitmq rabbitmqctl list_queues name type arguments
docker exec notifyhub-rabbitmq rabbitmqctl list_bindings source_name destination_name routing_key
```

Интеграционный тест:

```sh
set -a; . ./.env; set +a; go test -count=1 -tags=integration ./internal/broker
```
