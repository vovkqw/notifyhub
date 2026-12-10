# NotifyHub - операционный runbook

Практическое руководство для локального стенда. Команды выполняются из корня репозитория. Инфраструктура работает в Docker Compose, а `api`, `outbox` и `worker` запускаются отдельными процессами. CLI `cmd/replay` запускается по требованию и не является постоянно работающим сервисом.

Порты: PostgreSQL `localhost:5433` (база и пользователь `notifyhub`), RabbitMQ AMQP `5672`, Management UI `15672`, Prometheus `15692`, API `8081`, метрики API `9191`, метрики outbox `9192`, метрики worker `9193`.

Перед командами, которым нужны переменные:

```sh
set -a; . ./.env; set +a
```

## 1. Быстрая диагностика

### API

```sh
set -a; . ./.env; set +a
curl -fsS http://localhost:8081/healthz; echo
curl -s -o /dev/null -w 'readyz=%{http_code}\n' http://localhost:8081/readyz
curl -fsS http://localhost:9191/metrics >/dev/null && echo api_metrics=ok
```

`/healthz` отвечает `200`, пока жив процесс API. `/readyz` проверяет только PostgreSQL запросом `SELECT 1` с таймаутом 500 мс; RabbitMQ в проверку не входит. Код `503` на `/readyz` означает проблему с базой, а не с брокером.

### Worker и outbox

```sh
curl -fsS http://localhost:9193/metrics >/dev/null && echo worker_metrics=ok
curl -fsS http://localhost:9192/metrics >/dev/null && echo outbox_metrics=ok
```

У worker и outbox нет `/healthz`. Признак живого процесса - отвечающий metrics-порт и меняющиеся значения метрик. Если порт не отвечает, процесс не запущен или завершился.

### Зависимости и RabbitMQ

```sh
docker compose --env-file .env -f deploy/docker-compose.yml ps
docker exec notifyhub-rabbitmq rabbitmq-diagnostics -q ping
```

В compose входят `notifyhub-postgres`, `notifyhub-rabbitmq`, `notifyhub-mailhog` и `notifyhub-jaeger`. Webhook-приёмник `notifyhub-webhook-receiver` запускается только с профилем `demo`. Приложения в compose не входят, поэтому `ps` не показывает `api`, `outbox` и `worker`.

Очереди:

```sh
docker exec notifyhub-rabbitmq rabbitmqctl -q list_queues name type messages messages_ready messages_unacknowledged consumers | grep '^notify\.'
```

Метрики RabbitMQ:

```sh
set -a; . ./.env; set +a
curl -s -u "$RABBITMQ_USER:$RABBITMQ_PASSWORD" http://localhost:15692/metrics \
  | grep -E 'rabbitmq_queue_(messages_ready|messages_unacknowledged|consumers)'
```

В RabbitMQ 4.1 строка unacked называется `rabbitmq_queue_messages_unacked`; если нужна именно она, добавьте её в `grep`. Текущий `deploy/rabbitmq/rabbitmq.conf` не включает per-object metrics, поэтому значения здесь агрегированы; разбивку по очередям смотрите через `rabbitmqctl` или Management API.

### Метрики приложений

```sh
curl -s http://localhost:9193/metrics | grep -E '^(delivery_attempts_total|retry_scheduled_total|dlq_total|worker_duplicate_total)(\{| )'
curl -s http://localhost:9192/metrics | grep -E '^(outbox_pending|outbox_oldest_age_seconds|outbox_published_total)(\{| )'
```

### Чек-лист

- [ ] `/healthz` и `/readyz` отвечают `200`.
- [ ] Метрики на `9191`, `9192` и `9193` отвечают.
- [ ] `postgres`, `rabbitmq`, `mailhog` и `jaeger` в состоянии `healthy`.
- [ ] В `notify.*` нет устойчивого роста `messages_ready` или `messages_unacknowledged` без consumers.

## 2. DLQ

В `notify.dlq.email` и `notify.dlq.webhook` попадают два основных вида сообщений:

- `permanent_error`: постоянная ошибка, уведомление в статусе `failed`; повтор сам по себе не поможет.
- `transient_error` после исчерпания попыток: уведомление в статусе `dead`; по умолчанию это пятая неудача.
- Отдельно в DLQ может оказаться poison-сообщение, которое не удалось разобрать; оно отклоняется без requeue и уходит через `notify.dlx`.

### Посмотреть метаданные

Management UI: `http://localhost:15672` -> Queues -> `notify.dlq.email` или `notify.dlq.webhook` -> Get messages -> `Reject requeue true`.

Через Management API, не выводя тело сообщения (нужен `jq`):

```sh
set -a; . ./.env; set +a
curl -s -u "$RABBITMQ_USER:$RABBITMQ_PASSWORD" \
  -H 'Content-Type: application/json' \
  -X POST http://localhost:15672/api/queues/%2F/notify.dlq.email/get \
  -d '{"count":5,"ackmode":"reject_requeue_true","encoding":"auto","truncate":10000}' \
  | jq '.[] | {routing_key, headers: .properties.headers}'
```

Для webhook замените очередь на `notify.dlq.webhook`. `reject_requeue_true` возвращает сообщения в очередь. `jq` оставляет только routing key и headers, поэтому payload и возможные секреты в вывод не попадают. Не копируйте тела сообщений и `last_error` в тикеты и логи без необходимости.

Полезные headers: `x-message-id`, `x-notification-id`, `x-channel`, `x-attempt`, `x-last-error`, `x-death`.

### Проверить уведомление в БД

```sh
docker exec notifyhub-postgres psql -U notifyhub -d notifyhub -c "
SELECT id, channel, status, attempts, last_error, updated_at
FROM notifications
WHERE id = '<notification-id>';
"
```

История попыток:

```sh
docker exec notifyhub-postgres psql -U notifyhub -d notifyhub -c "
SELECT attempt_no, outcome, provider_status, left(error, 200) AS error, duration_ms, started_at
FROM notification_attempts
WHERE notification_id = '<notification-id>'
ORDER BY attempt_no;
"
```

`failed` означает постоянную ошибку, `dead` - исчерпание попыток. Если сообщение лежит в DLQ, а уведомление уже `pending`, `retrying` или `delivered`, это дубль или устаревшее сообщение: не purge-ьте очередь, дайте replay пропустить и подтвердить его.

### Replay из DLQ

```sh
make replay ARGS='--channel email --limit 10 --dry-run'
make replay ARGS='--channel email --limit 10 --notification <notification-id> --reason "DLQ triage" --yes'
```

По умолчанию `--limit` равен 10. `--dry-run` только показывает сообщения, не меняет БД и возвращает их в DLQ. Фактический replay запускается только с `--yes`. `--notification` сужает выборку до одного уведомления, `--reason` попадает в audit. Подробности - в разделе 7.

### Чек-лист

- [ ] Прочитаны headers сообщения, тело не сохранено в логах.
- [ ] По SQL понятны `status`, `attempts` и `last_error`.
- [ ] Причина классифицирована: `failed` или `dead`.
- [ ] Dry-run показывает ожидаемое число сообщений.
- [ ] Replay выполнен с `--reason` и `--yes`, очередь уменьшилась.
- [ ] Уведомление дошло до `delivered` или снова попало в DLQ с новой причиной.

## 3. Backlog и отставание consumers

### Как читать очередь

| Поле | Значение |
|---|---|
| `messages_ready` | Сообщения ждут доставки consumer'у. Устойчивый рост означает нехватку consumer'ов или остановленный worker. |
| `messages_unacknowledged` | Сообщения уже выданы consumer'у, но ещё не подтверждены. Рост при живых consumers означает медленный провайдер, зависший handler или проблему с БД. |
| `consumers` | Число активных consumer'ов на очереди. Для `notify.delivery.*` ожидаются worker'ы, для `notify.retry.*` и `notify.dlq.*` - ноль. |

`WORKER_CONCURRENCY` задаёт число независимых consumer'ов на каждый канал, по умолчанию 8. Каждый consumer использует prefetch 1, поэтому на `notify.delivery.email` и `notify.delivery.webhook` ожидаемо по 8 consumers, а суммарно на канал приходится до 8 unacked сообщений. `WORKER_PREFETCH` валидируется конфигом, но текущий worker создаёт consumers с prefetch 1; увеличивать его для разбора backlog бессмысленно.

Ноль consumers на `notify.retry.*` - норма: сообщения лежат там до истечения TTL и затем возвращаются в delivery. Ноль consumers на `notify.dlq.*` - тоже норма, DLQ читает только replay.

### Метрики worker

```sh
curl -s http://localhost:9193/metrics | grep -E '^(delivery_attempts_total|retry_scheduled_total|dlq_total|worker_duplicate_total)(\{| )'
```

- `delivery_attempts_total{outcome="success"}` растёт при успешных доставках.
- `delivery_attempts_total{outcome="transient_error"}` и `retry_scheduled_total` растут при временных ошибках и повторах.
- `dlq_total` растёт, когда сообщения уходят в DLQ.
- `worker_duplicate_total` считает доставки, пропущенные из-за занятого advisory lock. Это признак redelivery или дубля, а не потери.

### Состояния уведомлений

```sh
docker exec notifyhub-postgres psql -U notifyhub -d notifyhub -c "
SELECT channel, status, count(*)
FROM notifications
WHERE status IN ('pending', 'retrying', 'failed', 'dead')
GROUP BY channel, status
ORDER BY channel, status;
"
```

### Масштабирование worker

Увеличьте `WORKER_CONCURRENCY` в `.env`, например с 8 до 16, и перезапустите worker:

```sh
set -a; . ./.env; set +a
METRICS_ADDR=:9193 go run ./cmd/worker
```

Каждая единица добавляет по одному consumer'у на каждый канал. Наращивайте постепенно и следите за `messages_unacknowledged`, задержкой доставки, соединениями PostgreSQL и лимитами SMTP/HTTP-провайдера. Можно запустить несколько процессов worker с разными `METRICS_ADDR`; consumers суммируются, а advisory lock не даёт двум worker'ам отправить одно уведомление одновременно.

### Чек-лист

- [ ] `consumers` на `notify.delivery.*` соответствует ожидаемому.
- [ ] `messages_ready` не растёт при живых consumers.
- [ ] `messages_unacknowledged` не растёт из-за зависших handler'ов.
- [ ] Проверены `delivery_attempts_total`, `retry_scheduled_total`, `dlq_total` и `worker_duplicate_total`.
- [ ] После изменения `WORKER_CONCURRENCY` worker перезапущен и consumers появились.

## 4. Отставание outbox

### SQL

```sh
docker exec notifyhub-postgres psql -U notifyhub -d notifyhub -c "
SELECT count(*) AS pending, COALESCE(EXTRACT(EPOCH FROM now()-min(available_at)),0)::int AS oldest_due_age_seconds
FROM outbox
WHERE published_at IS NULL AND available_at <= now();
"

docker exec notifyhub-postgres psql -U notifyhub -d notifyhub -c "
SELECT count(*) AS claimed
FROM outbox
WHERE published_at IS NULL AND claimed_at IS NOT NULL;
"

docker exec notifyhub-postgres psql -U notifyhub -d notifyhub -c "
SELECT count(*)
FROM outbox
WHERE published_at IS NULL AND claimed_at IS NOT NULL AND claimed_at < now()-interval '5 minutes';
"
```

`pending` - готовые к публикации, но ещё не опубликованные события. В норме значение близко к нулю и не растёт устойчиво. `oldest_due_age_seconds` показывает возраст самого старого готового события: рост означает, что relay не успевает или не может публиковать. `claimed` может быть больше нуля во время обработки пачки; зависшие claim старше 5 минут должен снимать janitor раз в минуту. Если третья цифра не уменьшается, relay или janitor не работают.

### Метрики outbox

```sh
curl -s http://localhost:9192/metrics | grep -E '^(outbox_pending|outbox_oldest_age_seconds|outbox_published_total)(\{| )'
```

`outbox_pending` считает все неопубликованные события, включая claimed и ещё не наступившие по `available_at`; SQL-запрос `pending` выше считает только готовые к публикации. `outbox_oldest_age_seconds` считается только по готовым событиям и равен нулю, если готовых нет. `outbox_published_total{result="error"}` растёт при ошибках публикации.

Ошибки событий:

```sh
docker exec notifyhub-postgres psql -U notifyhub -d notifyhub -c "
SELECT id, event_type, attempts, left(last_error, 200) AS last_error, available_at
FROM outbox
WHERE published_at IS NULL
ORDER BY available_at
LIMIT 20;
"
```

### Что делать

1. Проверьте RabbitMQ и логи outbox. Если брокер недоступен, см. раздел 5.
2. Перезапустите relay, если процесс outbox завершился или завис:

```sh
set -a; . ./.env; set +a
METRICS_ADDR=:9192 go run ./cmd/outbox
```

3. Если брокер жив, а backlog большой, можно временно увеличить `OUTBOX_BATCH_SIZE` или запустить второй relay с другим `METRICS_ADDR`. Не удаляйте строки outbox и не выставляйте `published_at` вручную.
4. Если `claimed` завис и janitor не помогает, проверьте логи outbox и блокировки PostgreSQL. Не снимайте claim руками без понимания причины.

### Чек-лист

- [ ] `pending` и `oldest_due_age_seconds` не растут.
- [ ] Зависших claim старше 5 минут нет.
- [ ] `outbox_published_total{result="error"}` не растёт.
- [ ] В `last_error` нет постоянной ошибки маршрута или прав.
- [ ] После рестарта relay backlog уменьшается.

## 5. RabbitMQ недоступен

### Симптомы

- API продолжает принимать запросы, а `/readyz` может отвечать `200`: он проверяет только PostgreSQL.
- Outbox накапливает события, `outbox_pending` и `oldest_due_age_seconds` растут, в логах есть `outbox event publish failed` и ошибки подключения.
- Worker завершается или не имеет consumers; `messages_ready` в `notify.delivery.*` растёт.
- Management UI `http://localhost:15672` не открывается, `rabbitmq-diagnostics -q ping` завершается ошибкой.

Проверка:

```sh
docker compose --env-file .env -f deploy/docker-compose.yml ps rabbitmq
docker exec notifyhub-rabbitmq rabbitmq-diagnostics -q ping
```

### Почему данные не теряются

Уведомление и событие outbox создаются в одной транзакции PostgreSQL. Событие остаётся в outbox до успешной публикации с publisher confirm. Worker подтверждает сообщение только после commit результата. Очереди quorum, сообщения persistent. При обрыве соединения unacked сообщения возвращаются в очередь. Потеря возможна только при потере базы или volume RabbitMQ; доставка at-least-once допускает дубли, но не молчаливую потерю.

### Порядок восстановления

1. Поднять RabbitMQ и дождаться healthy:

```sh
docker compose --env-file .env -f deploy/docker-compose.yml up -d rabbitmq
docker inspect --format '{{.State.Health.Status}}' notifyhub-rabbitmq
docker exec notifyhub-rabbitmq rabbitmq-diagnostics -q ping
```

2. Запустить или перезапустить outbox, чтобы он разобрал накопленный backlog:

```sh
set -a; . ./.env; set +a
METRICS_ADDR=:9192 go run ./cmd/outbox
```

3. Запустить или перезапустить worker:

```sh
set -a; . ./.env; set +a
METRICS_ADDR=:9193 go run ./cmd/worker
```

4. API перезапускать не обязательно, если он жив и PostgreSQL доступен. Если процесс API падал, запустите его:

```sh
set -a; . ./.env; set +a
go run ./cmd/api
```

5. Проверить топологию и очереди:

```sh
docker exec notifyhub-rabbitmq rabbitmqctl -q list_queues name type messages messages_ready messages_unacknowledged consumers | grep '^notify\.'
docker exec notifyhub-rabbitmq rabbitmqctl -q list_bindings source_name destination_name routing_key | grep '^notify\.'
```

После старта outbox и worker должны появиться очереди `notify.delivery.*`, `notify.retry.*` и `notify.dlq.*`, а на delivery-очередях - consumers. `outbox_pending` должен пойти вниз.

### Чек-лист

- [ ] RabbitMQ healthy, `rabbitmq-diagnostics -q ping` успешен.
- [ ] Outbox запущен и публикует накопленные события.
- [ ] Worker запущен, на `notify.delivery.*` есть consumers.
- [ ] Топология и bindings на месте.
- [ ] `outbox_pending` уменьшается, новые уведомления доходят.
- [ ] Не выполнялись `make down-v`, purge очередей и удаление строк outbox.

## 6. Провайдер недоступен

### SMTP и MailHog

```sh
docker compose --env-file .env -f deploy/docker-compose.yml ps mailhog
curl -s -o /dev/null -w 'mailhog_api=%{http_code}\n' http://localhost:8025/api/v2/messages
nc -z localhost 1025 && echo smtp=open
```

MailHog UI: `http://localhost:8025`. Если SMTP или MailHog недоступен, worker получает сетевую ошибку или timeout и классифицирует её как transient. Письма не отправляются, но уведомление возвращается в retry.

### Webhook-приёмник

```sh
docker compose --env-file .env -f deploy/docker-compose.yml --profile demo up -d webhook-receiver
curl -s -o /dev/null -w 'receiver=%{http_code}\n' http://localhost:8090/healthz
```

Адрес приёмника в compose: host `8090` -> container `8088`. Ответ и задержку можно имитировать через `WEBHOOK_RECEIVER_STATUS` и `WEBHOOK_RECEIVER_DELAY` в `.env`. Код `500` намеренно воспроизводит временную ошибку; после проверки верните `200`.

### Что видно в статусах и метриках

```sh
curl -s http://localhost:9193/metrics | grep -E '^(delivery_attempts_total|retry_scheduled_total|dlq_total)(\{| )'
```

```sh
docker exec notifyhub-postgres psql -U notifyhub -d notifyhub -c "
SELECT id, channel, status, attempts, left(last_error, 200) AS last_error, updated_at
FROM notifications
WHERE status IN ('retrying', 'failed', 'dead')
ORDER BY updated_at DESC
LIMIT 20;
"
```

- `retrying`: временная ошибка, сообщение ждёт в `notify.retry.<channel>.<delay>` или уже вернулось в delivery.
- `failed`: постоянная ошибка, повтор не поможет до исправления адреса, endpoint'а, шаблона или payload.
- `dead`: исчерпаны все попытки, сообщение в DLQ и ждёт replay.

Очереди retry можно посмотреть командой из раздела 1. Ноль consumers на них - норма. По умолчанию задержки `5s`, `30s`, `2m`, `10m`, всего 5 попыток.

Классификация провайдеров:

| Канал | Transient | Permanent |
|---|---|---|
| Email | SMTP 4xx, сетевые ошибки, timeout | SMTP 5xx, некорректный адрес или сообщение, ошибка шаблона |
| Webhook | HTTP 408, 425, 429, 5xx, сетевые ошибки, timeout | Остальные 4xx, SSRF, ошибка redirect, выключенный endpoint, некорректный payload |

### Что делать

Не делайте ручной requeue и не purge-ьте retry/DLQ. Дождитесь backoff или восстановите провайдера. Для `dead` после восстановления используйте replay. Для `failed` сначала устраните постоянную причину, иначе replay снова приведёт к `failed`.

### Чек-лист

- [ ] Провайдер или приёмник отвечает ожидаемым кодом.
- [ ] В статусах нет роста `dead`, либо причина `dead` понятна.
- [ ] Retry-очереди не пусты только на время backoff.
- [ ] `delivery_attempts_total{outcome="transient_error"}` перестал расти после восстановления.
- [ ] Ручной requeue и purge не выполнялись.
- [ ] Для `dead` выполнен replay, для `failed` исправлена постоянная причина.

## 7. Replay

### Предусловия

- Применена миграция `000005_replay_audit` с таблицей `replay_audit`:

```sh
make migrate-status
docker exec notifyhub-postgres psql -U notifyhub -d notifyhub -c '\d replay_audit'
```

Если таблицы нет, примените миграции:

```sh
make migrate-up
```

- PostgreSQL и RabbitMQ доступны, `.env` загружен.
- Worker может продолжать работать; останавливать его для replay не нужно.
- В DLQ есть сообщения, а уведомление находится в `failed` или `dead`.

### Команды

Цель `make replay` принимает аргументы через `ARGS`:

```sh
make replay ARGS='--channel email --limit 10 --dry-run'
make replay ARGS='--channel email --limit 10 --notification <notification-id> --reason "provider recovered" --yes'
```

Флаги:

- `--channel email|webhook` - выбрать DLQ.
- `--notification <uuid>` - обработать только одно уведомление.
- `--limit N` - максимум сообщений, по умолчанию 10.
- `--dry-run` - показать план без изменений.
- `--reason "..."` - причина для audit.
- `--yes` - подтверждение фактического replay; без него не-dry-run не запускается.

### Dry-run

Dry-run читает не больше `--limit` сообщений, печатает план и возвращает сообщения в DLQ. Он не меняет БД и не подтверждает сообщения окончательно, поэтому не теряет DLQ. Это разовый просмотр, а не цикл: не запускайте его повторно без необходимости.

### Фактический replay

Фактический replay обрабатывает только уведомления в статусе `failed` или `dead`:

- переводит уведомление в `pending`;
- сбрасывает `attempts=0` и `last_error=NULL`;
- создаёт одно новое событие `outbox(delivery)` с новым `message_id` и `attempt=1`;
- пишет строку в `replay_audit` с `original_message_id`, `new_message_id`, `actor` и `reason`;
- подтверждает исходное DLQ-сообщение только после commit транзакции.

Старое сообщение повторно в `notify.delivery` не публикуется. `actor` формируется как `USER@hostname`. Relay публикует новое outbox-событие, после чего worker выполняет доставку.

Повторный replay уведомления в `pending` или `delivered` пропускается и подтверждается без создания новой outbox-строки и audit. Это защищает от дублей, если процесс упал после commit до ack.

### Audit

```sh
docker exec notifyhub-postgres psql -U notifyhub -d notifyhub -c "
SELECT notification_id, original_message_id, new_message_id, actor, reason, created_at
FROM replay_audit
ORDER BY created_at DESC
LIMIT 20;
"
```

Записи audit хранятся 90 дней. Срок задаётся `RETENTION_REPLAY_AUDIT` (по умолчанию `2160h`), очистку выполняет janitor outbox.

Метрика `replay_total{result}` учитывает результаты `success`, `skipped`, `error` и `dry_run`.

### Ошибки и защита

- Если падает транзакция сброса статуса, вставки outbox или audit, сообщение не подтверждается и возвращается в DLQ. После устранения причины replay можно повторить.
- Если commit прошёл, а ack не прошёл, сообщение вернётся в DLQ, но повторный replay увидит `pending` и пропустит его, затем подтвердит.
- `--limit` ограничивает пачку и защищает от шторма. Не запускайте replay всей DLQ без необходимости.
- Не-dry-run требует `--yes`. Для точечного разбора используйте `--notification`.
- Если после replay outbox не публикуется, смотрите раздел 4; уведомление останется в `pending` до публикации.

### Чек-лист

- [ ] Миграция `replay_audit` применена.
- [ ] PostgreSQL и RabbitMQ доступны.
- [ ] Dry-run показал ожидаемое число сообщений и не изменил БД.
- [ ] Фактический replay выполнен с `--reason` и `--yes`.
- [ ] В `replay_audit` есть запись с `actor` вида `USER@hostname`.
- [ ] DLQ уменьшилась, уведомление перешло в `pending`, затем в `delivered`.
- [ ] Повторный replay не создал вторую доставку.
