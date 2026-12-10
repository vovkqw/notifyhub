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

По одной очереди на канал и задержку. По умолчанию `RETRY_DELAYS=5s,30s,2m,10m`, поэтому создаются следующие очереди. Максимум попыток равен `len(RETRY_DELAYS)+1`, по умолчанию 5: после последней неудачи повтор не планируется, сообщение уходит в DLQ.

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
| `traceparent` | нет | W3C trace context producer-спана; worker извлекает его как parent для `worker.deliver` |
| `x-last-error` | нет | текст последней ошибки, не более 512 байт |

Публикация выполняется с `delivery_mode=2` (persistent), `mandatory=true` и publisher confirms. Consumer подтверждает сообщение вручную после commit транзакции в PostgreSQL.

Для delivery-сообщений `traceparent` в очереди - это контекст спана `outbox.publish`, созданного relay от сохранённого в outbox `trace_parent`. Исходный `trace_parent` из `notification.create` остаётся в БД как parent события, а relay инжектирует в AMQP header уже свой producer-контекст через `broker.AMQPCarrier`. Worker извлекает `traceparent` из headers и создаёт consumer-спан `worker.deliver`; при отсутствии header начинает новый trace. Retry и DLQ публикуются с контекстом текущего `worker.deliver`, а если активного контекста нет - с исходным `traceparent`. TTL и dead-letter сохраняют headers.

## Retry flow

Worker классифицирует ошибку доставки как `transient`, `permanent` или `canceled`. Успешная попытка сохраняется с outcome `success`, временная ошибка - `transient_error`, постоянная - `permanent_error`:

| Класс | Признаки |
|---|---|
| `transient` | email: SMTP 4xx, сетевые ошибки, timeout; webhook: HTTP 408, 425, 429, 5xx, сетевые ошибки, timeout |
| `permanent` | email: SMTP 5xx, некорректные адрес и сообщение; webhook: остальные 4xx, SSRF, redirect, некорректное сообщение, выключенный или отсутствующий endpoint |
| `canceled` | уведомление в статусе `canceled`, новая попытка не выполняется |

К `permanent` также относятся ошибки шаблона, payload и endpoint'а.

1. Worker выполняет попытку с номером `attempt` из сообщения.
2. `SaveResult` одной транзакцией сохраняет attempt, статус уведомления и `last_error`; commit выполняется до публикации retry или DLQ и до ack исходного сообщения.
3. `success`: уведомление получает `delivered`, исходное сообщение подтверждается.
4. `permanent_error`: уведомление сразу получает `failed`; worker публикует persistent-сообщение в `notify.dlx` с routing key `<channel>`, ждёт publisher confirm и подтверждает исходное сообщение.
5. `transient_error` до исчерпания попыток: уведомление получает `retrying`; worker публикует persistent-сообщение напрямую в `notify.retry` с routing key `retry.<channel>.<delay>` и `attempt + 1`, ждёт publisher confirm и подтверждает исходное сообщение.
6. Сообщение лежит в retry-очереди заданное в `x-message-ttl` время в миллисекундах. После истечения TTL RabbitMQ dead-letter'ит его в `notify.delivery` с routing key `<channel>`, и оно возвращается в `notify.delivery.<channel>`.
7. Задержка зависит от номера неудачной попытки (для значений по умолчанию):

| Неудачная попытка | Действие |
|---|---|
| 1 | retry через `5s`, `attempt=2` |
| 2 | retry через `30s`, `attempt=3` |
| 3 | retry через `2m`, `attempt=4` |
| 4 | retry через `10m`, `attempt=5` |
| 5 | DLQ, статус `dead` |

8. `transient_error` после последней попытки: уведомление получает `dead`; worker публикует сообщение в `notify.dlx` с routing key `<channel>`, ждёт publisher confirm и подтверждает исходное сообщение. При задержках по умолчанию это пятая неудача.
9. `canceled`: worker подтверждает сообщение без retry и DLQ.
10. Worker не использует `nack(requeue=true)`, поэтому горячего цикла нет. Если сохранение результата или публикация retry/DLQ завершились ошибкой, handler возвращает ошибку, сообщение остаётся unacked, а `Run` завершается с ошибкой; supervisor перезапускает consumer.

Текст ошибки attempt ограничен 1 КиБ, значение `x-last-error` в retry/DLQ сообщении - 512 байтами. Poison-сообщение, которое не удалось разобрать, отклоняется `Nack(false, false)` и через `notify.dlx` попадает в `notify.dlq.<channel>`; `x-delivery-limit=20` страхует очередь.

Retry и DLQ переносят trace-контекст: worker публикует сообщение с `traceparent` текущего спана `worker.deliver`, а при отсутствии активного контекста - с исходным `traceparent` входящего сообщения. TTL-очередь и dead-letter не сбрасывают headers, поэтому цепочка trace сохраняется между попытками.

## DLQ flow

1. В DLQ `notify.dlq.<channel>` попадают два вида сообщений:
   - `permanent_error`: статус `failed` сохраняется до публикации, затем сообщение публикуется в `notify.dlx` с routing key `<channel>`;
   - `transient_error` после исчерпания попыток: статус `dead`, затем публикация в `notify.dlx`.
2. Исходное сообщение подтверждается только после успешной публикации в DLQ.
3. Оператор смотрит очередь `notify.dlq.<channel>` в Management UI, Management API или через `rabbitmqctl`.
4. `cmd/replay` (`make replay`) читает DLQ с manual ack. Dry-run печатает план и возвращает сообщения через `Nack(requeue=true)`, не меняя БД. Фактический replay требует `--yes` и сбрасывает `failed`/`dead` в `pending`, `attempts=0`, `last_error=NULL`; в одной транзакции создаются новое событие `outbox(delivery)` с новым delivery ID и строка `replay_audit`. Исходное DLQ-сообщение подтверждается только после commit.
5. Старое сообщение повторно в `notify.delivery` не публикуется. Повторный replay уведомления в `pending` или `delivered` пропускается и подтверждается без новой доставки. Audit хранится 90 дней (`RETENTION_REPLAY_AUDIT`), очистка выполняется janitor.

`notifyhub_replay_total{result}` учитывает результаты `success`, `skipped`, `error` и `dry_run`. Метрика создаётся процессом `cmd/replay`; это one-shot CLI без HTTP-сервера, поэтому Prometheus её не скрейпит.

## Publisher и Consumer

Publisher использует отдельный channel в confirm mode и сериализует публикации mutex-ом. Каждая публикация выполняется с `delivery_mode=2` и `mandatory=true`, ждёт `DeferredConfirmation` до 5 секунд и возвращает ошибку при nack, таймауте или `basic.return` для unroutable сообщения. Возвраты сопоставляются по `MessageId`. `Close` закрывает channel в пределах 10 секунд и не закрывает общее соединение.

Consumer открывает отдельный channel на каждый экземпляр, ставит `Qos(prefetch, 0, false)` и использует ручной ack. Handler возвращает outcome и ошибку: успешная обработка подтверждается `Ack(false)`, а ошибка сохранения результата или публикации retry/DLQ возвращается из handler, сообщение остаётся unacked, `Run` завершается с ошибкой, и supervisor перезапускает consumer. `Nack(requeue=true)` не используется. Неразобранное сообщение и паника обработчика отклоняются `Nack(false, false)` без requeue. `NotifyCancel` и закрытие channel завершают `Run` с ошибкой, чтобы supervisor перезапустил consumer. `Close` ждёт in-flight handler и закрывает channel в пределах 10 секунд.

Логи broker содержат только `message_id`, `notification_id`, `channel`, `attempt`, `outcome` и `duration_ms`. Тело сообщения и произвольные headers не логируются.

Метрики broker:

| Метрика | Labels | Смысл |
|---|---|---|
| `notifyhub_broker_publish_total` | `result` | Публикации: `success`, `error`, `unroutable`, `nack`, `timeout` |
| `notifyhub_broker_consume_total` | `result` | Обработка: `ack`, `nack`, `error` |
| `notifyhub_broker_reconnects_total` | - | Переподключения к broker |

Метрики worker:

| Метрика | Labels | Смысл |
|---|---|---|
| `notifyhub_delivery_attempts_total` | `channel`, `outcome` | Попытки доставки: `success`, `transient_error`, `permanent_error` |
| `notifyhub_delivery_duration_seconds` | `channel` | Гистограмма длительности доставки |
| `notifyhub_retry_scheduled_total` | `channel` | Запланированные retry |
| `notifyhub_dlq_total` | `channel` | Публикации в DLQ |
| `notifyhub_worker_in_flight` | `channel` | Доставки в обработке; растёт перед handler и уменьшается после него |
| `notifyhub_worker_duplicate_total` | `channel` | Доставки, пропущенные из-за занятого advisory lock |
| `notifyhub_provider_errors_total` | `channel`, `class` | Ошибки провайдера: `transient`, `permanent` |
| `notifyhub_worker_panic_total` | - | Восстановленные паники worker |

## Outbox relay

Relay забирает готовые события через один `UPDATE` с `FOR UPDATE SKIP LOCKED` и lease-полями `claimed_at`/`claimed_by`. Транзакция не удерживается на время публикации: claim фиксируется сразу, а зависшие lease старше 5 минут возвращает janitor.

Публикация идёт в `notify.delivery`, `notify.retry` или `notify.dlx` по `event_type`, с routing key канала и заголовками из payload. `published_at` ставится только после publisher confirm; для события `delivery` той же транзакцией статус уведомления переводится из `scheduled` в `pending`. Для каждого события relay создаёт producer-спан `outbox.publish` от `outbox.trace_parent`; в публикуемое сообщение через AMQP carrier инжектируется контекст этого спана, а при пустом значении используется исходный `trace_parent`.

Ошибка публикации увеличивает `attempts`, сохраняет `last_error`, очищает lease и переносит `available_at` на `min(2^attempts * 1s, 1m)` плюс jitter до 500 мс. Событие не теряется: следующий проход заберёт его после backoff, падение между publish и update даёт at-least-once дубль.

Janitor запускается раз в минуту под `pg_try_advisory_xact_lock`: снимает зависшие claim, удаляет опубликованные строки старше `RETENTION_OUTBOX` и истёкшие ключи идемпотентности.

Метрики outbox:

| Метрика | Labels | Смысл |
|---|---|---|
| `notifyhub_outbox_pending` | - | Число неопубликованных событий, включая claimed и ещё не наступившие по `available_at` |
| `notifyhub_outbox_oldest_age_seconds` | - | Возраст самой старой готовой к публикации строки |
| `notifyhub_outbox_published_total` | `result` | Публикации: `success`, `error` |

Gauge outbox обновляет отдельный reporter раз в 5 секунд независимо от relay и соединения с RabbitMQ; relay дополнительно обновляет их после пачки. Значения могут отставать от БД до 5 секунд, но не замирают при переподключении.

## Декларация и переподключение

Сервисы вызывают один builder с одинаковым `RETRY_DELAYS` и идемпотентно объявляют exchanges, queues и bindings при старте и после каждого переподключения. Повторная декларация с теми же аргументами завершается успешно.

Подключением управляет `broker.Manager`. На каждом новом соединении manager заново объявляет топологию, затем запускает per-connection handler: worker создаёт publisher и N consumers, outbox - publisher и relay. Backoff после потери связи растёт с 1s до 30s с джиттером 50-100%, метрика `notifyhub_broker_reconnects_total` считает успешные переподключения. Publisher живёт в рамках соединения: при обрыве старый channel закрывается, после reconnect создаётся новый. Сообщения публикуются с `delivery_mode=2` (persistent); неопубликованные события остаются в outbox, а unacked доставки возвращаются в очередь.

Если exchange или queue уже существует с другими аргументами, RabbitMQ возвращает `PRECONDITION_FAILED` и закрывает channel. При изменении аргументов нужно менять имя exchange или queue либо версионировать его.

Имена retry-очередей содержат метку задержки, поэтому изменённый набор задержек добавляет новые retry-очереди. Старые очереди остаются, пока их не удалить.

## Prometheus

Compose запускает `prom/prometheus:v3.5.0` с конфигом `deploy/prometheus/prometheus.yml` и правилами `deploy/prometheus/alerts.yml` на `http://localhost:9090`. Scrape interval 5s, evaluation interval 10s, retention 7d: job `notifyhub-api` - `api:9091`, `notifyhub-outbox` - `outbox:9092`, `notifyhub-worker` - `worker:9093`; job `rabbitmq` забирает plugin-метрики с `rabbitmq:15692`. На хосте метрики приложений опубликованы как `9191`, `9192` и `9193`. История хранится в volume `prom_data`: `make down` её сохраняет, `make down-v` удаляет.

Метрики RabbitMQ: `rabbitmq_queue_messages_ready`, `rabbitmq_queue_messages_unacked`, `rabbitmq_queue_consumers`, `rabbitmq_connections`. Per-object metrics включены, поэтому queue-серии содержат label `queue`; для алертов и dashboard используются фильтры `queue=~"notify\\.delivery\\..*"` и `queue=~"notify\\.dlq\\..*"` с `sum`/`max`.

`api`, `outbox` и `worker` используют один центральный `Metrics` с приватным реестром и префиксом `notifyhub_`. Скалярные gauge есть во всех этих процессах, поэтому для outbox gauge используется `job="notifyhub-outbox"`, для `notifyhub_worker_in_flight` - `job="notifyhub-worker"`. Серии `CounterVec` появляются только после первого использования. `/metrics` и Prometheus не имеют аутентификации и рассчитаны на локальный стенд.

Grafana `grafana/grafana:11.5.0` доступна на `http://localhost:3000` с провижиненным datasource UID `prometheus` и dashboard `NotifyHub Overview`; JSON лежит в `deploy/grafana/dashboards/notifyhub.json`. Алерты `NotifyHubDLQNotEmpty`, `NotifyHubOutboxLag`, `NotifyHubDeliveryErrorRate`, `NotifyHubQueueBacklog`, `NotifyHubNoConsumers` и `NotifyHubReconnectStorm` описаны в `deploy/prometheus/alerts.yml`; их состояние видно в Prometheus UI `/alerts`.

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
