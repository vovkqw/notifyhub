# NotifyHub - операционный runbook

Практическое руководство для локального стенда. Команды выполняются из корня репозитория. `make up` поднимает полный compose-стек: PostgreSQL, RabbitMQ, MailHog, Jaeger, Prometheus, Grafana, one-shot `migrate`, `api`, `outbox` и `worker`, и ждёт готовности сервисов. Локальный запуск через `go run ./cmd/...` остаётся альтернативой для разработки. CLI `cmd/replay` запускается по требованию и не является постоянно работающим сервисом.

Порты: PostgreSQL `localhost:5433` (база и пользователь `notifyhub`), RabbitMQ AMQP `5672`, Management UI `15672`, RabbitMQ metrics `15692`, Prometheus `9090`, Grafana `3000`, API `8081`, метрики API `9191`, метрики outbox `9192`, метрики worker `9193`, Jaeger UI `16686`, OTLP gRPC `4317`.

Перед командами, которым нужны переменные:

```sh
set -a; . ./.env; set +a
```

## 1. Быстрая диагностика

### Сервисы compose

```sh
docker compose --env-file .env -f deploy/docker-compose.yml ps
docker compose --env-file .env -f deploy/docker-compose.yml ps -a migrate
```

Ожидаются `healthy`: `notifyhub-postgres`, `notifyhub-rabbitmq`, `notifyhub-mailhog`, `notifyhub-jaeger`, `notifyhub-prometheus`, `notifyhub-grafana`, `notifyhub-api`, `notifyhub-outbox` и `notifyhub-worker`. `notifyhub-migrate` - one-shot: завершается с кодом 0 и остаётся в состоянии exited.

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
curl -fsS http://localhost:9192/healthz; echo
curl -fsS http://localhost:9193/healthz; echo
curl -fsS http://localhost:9193/metrics >/dev/null && echo worker_metrics=ok
curl -fsS http://localhost:9192/metrics >/dev/null && echo outbox_metrics=ok
```

У worker и outbox есть `/healthz` на metrics-порту. В compose эти endpoint'ы используют healthcheck'и `/worker -healthcheck` и `/outbox -healthcheck`; проверка подтверждает, что жив процесс, но не проверяет RabbitMQ. Metrics mux отдаёт `/metrics` и `/healthz`. Если порт не отвечает, процесс не запущен или завершился.

### Зависимости и RabbitMQ

```sh
docker compose --env-file .env -f deploy/docker-compose.yml ps
docker exec notifyhub-rabbitmq rabbitmq-diagnostics -q ping
```

Compose включает `notifyhub-postgres`, `notifyhub-rabbitmq`, `notifyhub-mailhog`, `notifyhub-jaeger`, `notifyhub-prometheus`, `notifyhub-grafana`, one-shot `notifyhub-migrate` и app-сервисы `notifyhub-api`, `notifyhub-outbox`, `notifyhub-worker`. Webhook-приёмник `notifyhub-webhook-receiver` запускается только с профилем `demo`.

Очереди:

```sh
docker exec notifyhub-rabbitmq rabbitmqctl -q list_queues name type messages messages_ready messages_unacknowledged consumers | grep '^notify\.'
```

Метрики RabbitMQ:

```sh
curl -s http://localhost:15692/metrics \
  | grep -E '^rabbitmq_(queue_messages_ready|queue_messages_unacked|queue_consumers|connections)'
```

В RabbitMQ 4.1 unacked называется `rabbitmq_queue_messages_unacked`. В `deploy/rabbitmq/rabbitmq.conf` включены per-object metrics, поэтому queue-серии содержат label `queue`; для сводки агрегируйте их через `sum`/`max`. Endpoint plugin не требует аутентификации.

### Метрики приложений

```sh
curl -s http://localhost:9193/metrics | grep -E '^notifyhub_(delivery_attempts_total|delivery_duration_seconds|retry_scheduled_total|dlq_total|worker_in_flight|worker_duplicate_total|provider_errors_total|worker_panic_total)(\{| )'
curl -s http://localhost:9192/metrics | grep -E '^notifyhub_(outbox_pending|outbox_oldest_age_seconds|outbox_published_total)(\{| )'
curl -s http://localhost:9193/metrics | grep '^notifyhub_broker_reconnects_total'
curl -s http://localhost:9192/metrics | grep '^notifyhub_broker_reconnects_total'
```

`api`, `outbox` и `worker` собирают один центральный `Metrics` с приватным `prometheus.Registry`; `metrics.Handler()` использует `promhttp.HandlerFor`. Go- и process-коллекторы включены, глобальный `prometheus.DefaultRegisterer` не используется.

Gauge outbox обновляет отдельный reporter раз в 5 секунд независимо от relay и соединения с RabbitMQ; relay дополнительно обновляет их после пачки. Поэтому значения могут отставать от БД до 5 секунд, но не замирают при переподключении. `notifyhub_outbox_pending` включает claimed и ещё не наступившие по `available_at` события, `notifyhub_outbox_oldest_age_seconds` считается только по готовым.

`notifyhub_worker_in_flight{channel}` увеличивается перед обработкой доставки и уменьшается после неё в `cmd/worker`; это число одновременно обрабатываемых сообщений, а не размер очереди.

`api`, `outbox` и `worker` собирают один и тот же центральный реестр, поэтому скалярные gauge видны во всех этих процессах. Для outbox gauge используйте `job="notifyhub-outbox"`, для in-flight - `job="notifyhub-worker"`. Серии `CounterVec` появляются только после первого использования: пустая выборка сразу после старта ожидаема.

### Prometheus

Compose запускает `prom/prometheus:v3.5.0` с конфигом `deploy/prometheus/prometheus.yml` и правилами `deploy/prometheus/alerts.yml`. Prometheus доступен на `http://localhost:9090`, скрейпит приложения и RabbitMQ каждые 5 секунд, вычисляет правила каждые 10 секунд и хранит данные 7 дней в `prom_data`. Jobs: `prometheus`, `notifyhub-api`, `notifyhub-outbox`, `notifyhub-worker` и `rabbitmq`.

Поток метрик: процесс создаёт `Metrics` и приватный реестр -> `promhttp` отдаёт его на `/metrics` порта `9091`, `9092` или `9093` внутри контейнера -> на хосте это `9191`, `9192` и `9193` -> Prometheus скрейпит `api:9091`, `outbox:9092`, `worker:9093` -> данные попадают в `prom_data`. RabbitMQ plugin отдаёт свои метрики на `rabbitmq:15692`, их забирает job `rabbitmq`. `cmd/replay` создаёт `notifyhub_replay_total`, но это one-shot CLI без HTTP-сервера, поэтому Prometheus его не скрейпит.

Проверка targets и значения `up`:

```sh
curl -s http://localhost:9090/api/v1/targets | jq -r '.data.activeTargets[] | [.labels.job, .health] | @tsv'
curl -sG http://localhost:9090/api/v1/query --data-urlencode 'query=up' \
  | jq -r '.data.result[] | [.metric.job, .value[1]] | @tsv'
```

Ожидаются пять targets в состоянии `up`: `prometheus`, `notifyhub-api`, `notifyhub-outbox`, `notifyhub-worker` и `rabbitmq`. Если target `down`, смотрите `lastError` в ответе `/api/v1/targets` и логи Prometheus:

```sh
docker compose --env-file .env -f deploy/docker-compose.yml logs --tail=50 prometheus
curl -fsS http://localhost:9191/metrics >/dev/null && echo api_metrics=ok
```

Запросы приложений:

```sh
curl -sG http://localhost:9090/api/v1/query \
  --data-urlencode 'query=notifyhub_outbox_pending{job="notifyhub-outbox"}' \
  | jq -r '.data.result[] | [.metric.job, .value[1]] | @tsv'
curl -sG http://localhost:9090/api/v1/query \
  --data-urlencode 'query=sum by (channel) (notifyhub_worker_in_flight{job="notifyhub-worker"})' \
  | jq -r '.data.result[] | [.metric.channel, .value[1]] | @tsv'
curl -sG http://localhost:9090/api/v1/query \
  --data-urlencode 'query=rate(notifyhub_http_requests_total{job="notifyhub-api"}[5m])' \
  | jq -r '.data.result[] | [.metric.method, .metric.code, .value[1]] | @tsv'
```

Ожидаемо: `notifyhub_outbox_pending` близок к нулю и не растёт; `notifyhub_worker_in_flight` в простое равен нулю, под нагрузкой не превышает `WORKER_CONCURRENCY` на канал на процесс; `rate` появляется после нескольких скрейпов и первых запросов. Пустой результат для `CounterVec` до первого события - норма.

Запросы RabbitMQ:

```sh
curl -sG http://localhost:9090/api/v1/query \
  --data-urlencode 'query=sum by (queue) (rabbitmq_queue_messages_ready{queue=~"notify\\.delivery\\..*"})' \
  | jq -r '.data.result[] | [.metric.queue, .value[1]] | @tsv'
curl -sG http://localhost:9090/api/v1/query \
  --data-urlencode 'query=sum by (queue) (rabbitmq_queue_messages_unacked{queue=~"notify\\.delivery\\..*"})' \
  | jq -r '.data.result[] | [.metric.queue, .value[1]] | @tsv'
curl -sG http://localhost:9090/api/v1/query \
  --data-urlencode 'query=sum by (queue) (rabbitmq_queue_consumers{queue=~"notify\\.delivery\\..*"})' \
  | jq -r '.data.result[] | [.metric.queue, .value[1]] | @tsv'
curl -sG http://localhost:9090/api/v1/query \
  --data-urlencode 'query=rabbitmq_connections' \
  | jq -r '.data.result[] | [.metric.job, .value[1]] | @tsv'
```

`rabbitmq_queue_messages_ready` и `rabbitmq_queue_messages_unacked` должны быть стабильны, `rabbitmq_queue_consumers` - соответствовать числу consumer'ов worker, `rabbitmq_connections` - больше нуля. Per-object metrics включены, поэтому queue-серии содержат label `queue`; агрегируйте их через `sum`/`max`.

Проверка конфига, правил и формата exposition:

```sh
docker exec notifyhub-prometheus promtool check config /etc/prometheus/prometheus.yml
docker exec notifyhub-prometheus promtool check rules /etc/prometheus/alerts.yml
for port in 9191 9192 9193; do
  curl -s "http://localhost:$port/metrics" | docker exec -i notifyhub-prometheus promtool check metrics
done
```

`promtool check config` и `promtool check rules` должны завершиться без ошибок, `promtool check metrics` не должен печатать замечаний. Метрики и Prometheus не имеют аутентификации и рассчитаны на локальный стенд; не публикуйте порты `9090` и `919x` наружу.

### Grafana

Grafana `grafana/grafana:11.5.0` доступна на `http://localhost:3000`; локальные учётные данные задаются `GRAFANA_ADMIN_USER` и `GRAFANA_ADMIN_PASSWORD` в `.env`, по умолчанию `admin`/`admin`. Provisioning лежит в `deploy/grafana/provisioning`: datasource `Prometheus` с фиксированным UID `prometheus` и файловый provider dashboard'ов. Dashboard `NotifyHub Overview` читается из `deploy/grafana/dashboards/notifyhub.json` и доступен сразу после старта.

Проверка provisioning:

```sh
curl -s -u admin:admin http://localhost:3000/api/health | jq -r '.database'
curl -s -u admin:admin http://localhost:3000/api/datasources/uid/prometheus | jq -r '.uid'
curl -s -u admin:admin 'http://localhost:3000/api/search?query=NotifyHub' | jq -r '.[] | [.uid, .title] | @tsv'
```

Dashboard содержит панели Create RPS, Delivery Success/Error, Delivery Error Rate, Delivery Latency p50/p95/p99, Retry/DLQ Rate, DLQ Messages, Delivery Queue Depth/Consumers, Outbox Oldest Due Age, Outbox Pending и In Flight. Переменные `channel` и `interval` заданы в JSON; при нулевом трафике панели показывают ноль благодаря `or vector(0)`, а не ошибку.

Alert rules:

| Алерт | Условие | `for` |
|---|---|---|
| `NotifyHubDLQNotEmpty` | `sum(rabbitmq_queue_messages_ready{queue=~"notify\\.dlq\\..*"}) > 0` | 5m |
| `NotifyHubOutboxLag` | `notifyhub_outbox_oldest_age_seconds > 30` | 5m |
| `NotifyHubDeliveryErrorRate` | доля неуспешных попыток > 5% | 10m |
| `NotifyHubQueueBacklog` | `sum(rabbitmq_queue_messages_ready{queue=~"notify\\.delivery\\..*"}) > 1000` | 10m |
| `NotifyHubNoConsumers` | `min(rabbitmq_queue_consumers{queue=~"notify\\.delivery\\..*"}) == 0` | 2m |
| `NotifyHubReconnectStorm` | `increase(notifyhub_broker_reconnects_total[10m]) > 3` | 0m |

Состояние правил и сработавшие алерты:

```sh
curl -s http://localhost:9090/api/v1/rules | jq -r '.data.groups[].rules[] | [.name, .state] | @tsv'
curl -s http://localhost:9090/api/v1/alerts | jq -r '.data.alerts[] | [.labels.alertname, .state] | @tsv'
```

В Prometheus UI правила видны на `http://localhost:9090/alerts`. Для проверки сценариев отказа: остановите `worker` и создайте уведомления - `NotifyHubNoConsumers` перейдёт в `firing` через 2 минуты; отправьте постоянную ошибку webhook в DLQ - `NotifyHubDLQNotEmpty` сработает через 5 минут; остановите RabbitMQ при непустом outbox - `NotifyHubOutboxLag` сработает через 5 минут после роста возраста готового события.

### Чек-лист

- [ ] `compose ps` показывает `healthy` для infra и app-сервисов, `migrate` завершился с кодом 0.
- [ ] `/healthz` и `/readyz` отвечают `200`.
- [ ] `/healthz` и `/metrics` на `9191`, `9192` и `9193` отвечают.
- [ ] Пять targets Prometheus в состоянии `up`.
- [ ] `promtool check config` и `promtool check rules` проходят без ошибок.
- [ ] Grafana отдаёт datasource `prometheus` и dashboard `NotifyHub Overview`.
- [ ] `notifyhub_broker_reconnects_total` растёт только при переподключениях.
- [ ] `notifyhub_outbox_pending{job="notifyhub-outbox"}` и `notifyhub_worker_in_flight{job="notifyhub-worker"}` не растут без причины.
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
curl -s http://localhost:9193/metrics | grep -E '^notifyhub_(delivery_attempts_total|delivery_duration_seconds|retry_scheduled_total|dlq_total|worker_in_flight|worker_duplicate_total|provider_errors_total|worker_panic_total)(\{| )'
```

- `notifyhub_delivery_attempts_total{outcome="success"}` растёт при успешных доставках, `notifyhub_delivery_duration_seconds` показывает их длительность.
- `notifyhub_delivery_attempts_total{outcome="transient_error"}` и `notifyhub_retry_scheduled_total` растут при временных ошибках и повторах.
- `notifyhub_dlq_total` растёт, когда сообщения уходят в DLQ.
- `notifyhub_worker_duplicate_total{channel}` считает доставки, пропущенные из-за занятого advisory lock. Это признак redelivery или дубля, а не потери.
- `notifyhub_provider_errors_total{channel,class}` разделяет ошибки провайдера на `transient` и `permanent`; `notifyhub_worker_panic_total` считает восстановленные паники.
- `notifyhub_worker_in_flight{channel}` показывает одновременно обрабатываемые доставки. В простое - ноль, под нагрузкой - до `WORKER_CONCURRENCY` на канал на процесс. Gauge есть во всех процессах, смотрите `job="notifyhub-worker"`.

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

Увеличьте `WORKER_CONCURRENCY` в `.env`, например с 8 до 16, и пересоздайте worker:

```sh
docker compose --env-file .env -f deploy/docker-compose.yml up -d --build worker
```

Для локального запуска без compose:

```sh
set -a; . ./.env; set +a
METRICS_ADDR=:9193 go run ./cmd/worker
```

Каждая единица добавляет по одному consumer'у на каждый канал. Наращивайте постепенно и следите за `messages_unacknowledged`, задержкой доставки, соединениями PostgreSQL и лимитами SMTP/HTTP-провайдера. Можно запустить несколько процессов worker с разными `METRICS_ADDR`; consumers суммируются, а advisory lock не даёт двум worker'ам отправить одно уведомление одновременно.

### Чек-лист

- [ ] `consumers` на `notify.delivery.*` соответствует ожидаемому.
- [ ] `messages_ready` не растёт при живых consumers.
- [ ] `messages_unacknowledged` не растёт из-за зависших handler'ов.
- [ ] Проверены `notifyhub_delivery_attempts_total`, `notifyhub_retry_scheduled_total`, `notifyhub_dlq_total`, `notifyhub_worker_duplicate_total` и `notifyhub_worker_in_flight`.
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
curl -s http://localhost:9192/metrics | grep -E '^notifyhub_(outbox_pending|outbox_oldest_age_seconds|outbox_published_total)(\{| )'
```

`notifyhub_outbox_pending` считает все неопубликованные события, включая claimed и ещё не наступившие по `available_at`; SQL-запрос `pending` выше считает только готовые к публикации. `notifyhub_outbox_oldest_age_seconds` считается только по готовым событиям и равен нулю, если готовых нет. `notifyhub_outbox_published_total{result="error"}` растёт при ошибках публикации.

Gauge обновляет отдельный reporter раз в 5 секунд, поэтому расхождение с SQL до 5 секунд нормально, но при недоступном RabbitMQ значения продолжают расти. Скалярные gauge есть и в других процессах; для outbox используйте `job="notifyhub-outbox"`.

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

1. Проверьте RabbitMQ и логи outbox. Если брокер недоступен, см. раздел 5: outbox остаётся запущенным и переподключается сам.
2. Если контейнер outbox не запущен или процесс завис, пересоздайте его:

```sh
docker compose --env-file .env -f deploy/docker-compose.yml up -d --build outbox
```

Для локального запуска без compose:

```sh
set -a; . ./.env; set +a
METRICS_ADDR=:9192 go run ./cmd/outbox
```

3. Если брокер жив, а backlog большой, можно временно увеличить `OUTBOX_BATCH_SIZE` и пересоздать outbox или запустить второй relay с другим `METRICS_ADDR` вне compose. Не удаляйте строки outbox и не выставляйте `published_at` вручную.
4. Если `claimed` завис и janitor не помогает, проверьте логи outbox и блокировки PostgreSQL. Не снимайте claim руками без понимания причины.

### Чек-лист

- [ ] `pending` и `oldest_due_age_seconds` не растут.
- [ ] Зависших claim старше 5 минут нет.
- [ ] `notifyhub_outbox_published_total{result="error"}` не растёт.
- [ ] В `last_error` нет постоянной ошибки маршрута или прав.
- [ ] После восстановления связи или рестарта relay backlog уменьшается.

## 5. RabbitMQ недоступен

### Симптомы

- API продолжает принимать запросы, а `/readyz` может отвечать `200`: он проверяет только PostgreSQL.
- Outbox остаётся запущенным, накапливает события: `notifyhub_outbox_pending{job="notifyhub-outbox"}` и `notifyhub_outbox_oldest_age_seconds{job="notifyhub-outbox"}` растут, в логах есть `broker reconnect backoff` и ошибки публикации.
- Worker остаётся запущенным, но во время обрыва не имеет consumers; `messages_ready` в `notify.delivery.*` растёт, в логах есть `broker reconnect backoff`.
- Management UI `http://localhost:15672` не открывается, `rabbitmq-diagnostics -q ping` завершается ошибкой.
- Healthcheck'и `api`, `outbox` и `worker` могут оставаться `healthy`: они проверяют HTTP или metrics-порт процесса, а не RabbitMQ.

Проверка:

```sh
docker compose --env-file .env -f deploy/docker-compose.yml ps
docker compose --env-file .env -f deploy/docker-compose.yml logs --tail=100 outbox worker
docker exec notifyhub-rabbitmq rabbitmq-diagnostics -q ping
curl -fsS http://localhost:9192/healthz; echo
curl -fsS http://localhost:9193/healthz; echo
```

### Почему данные не теряются

Уведомление и событие outbox создаются в одной транзакции PostgreSQL. Событие остаётся в outbox до успешной публикации с publisher confirm. Worker подтверждает сообщение только после commit результата. Очереди quorum, сообщения persistent. При обрыве соединения unacked сообщения возвращаются в очередь. `broker.Manager` переподключается с backoff 1s→30s и джиттером, заново объявляет топологию и перезапускает handler на новом соединении; publisher создаётся заново, старый закрывается. Неопубликованные строки outbox ждут в PostgreSQL, поэтому потеря возможна только при потере базы или volume RabbitMQ; доставка at-least-once допускает дубли, но не молчаливую потерю.

### Порядок восстановления

1. Поднять RabbitMQ и дождаться healthy:

```sh
docker compose --env-file .env -f deploy/docker-compose.yml up -d rabbitmq
docker inspect --format '{{.State.Health.Status}}' notifyhub-rabbitmq
docker exec notifyhub-rabbitmq rabbitmq-diagnostics -q ping
```

2. Не перезапускайте `outbox` и `worker`: они переподключаются сами, обычно в пределах 30s с джиттером. Проверьте, что процессы живы и переподключение произошло:

```sh
docker compose --env-file .env -f deploy/docker-compose.yml ps api outbox worker rabbitmq
curl -s http://localhost:9193/metrics | grep '^notifyhub_broker_reconnects_total'
curl -s http://localhost:9192/metrics | grep '^notifyhub_broker_reconnects_total'
```

Значение `notifyhub_broker_reconnects_total` должно увеличиться после восстановления; в логах появляется `broker connection established`. Ручной restart не требуется.

3. Если процесс `outbox` или `worker` не был запущен (например, локальный запуск без compose), запустите каждый процесс в отдельном терминале:

```sh
set -a; . ./.env; set +a
METRICS_ADDR=:9192 go run ./cmd/outbox
```

```sh
set -a; . ./.env; set +a
METRICS_ADDR=:9193 go run ./cmd/worker
```

4. API перезапускать не обязательно, если он жив и PostgreSQL доступен.

5. Проверить топологию и очереди:

```sh
docker exec notifyhub-rabbitmq rabbitmqctl -q list_queues name type messages messages_ready messages_unacknowledged consumers | grep '^notify\.'
docker exec notifyhub-rabbitmq rabbitmqctl -q list_bindings source_name destination_name routing_key | grep '^notify\.'
```

После reconnect manager заново объявляет очереди `notify.delivery.*`, `notify.retry.*` и `notify.dlq.*`, а на delivery-очередях появляются consumers. `notifyhub_outbox_pending{job="notifyhub-outbox"}` должен пойти вниз.

### Чек-лист

- [ ] RabbitMQ healthy, `rabbitmq-diagnostics -q ping` успешен.
- [ ] `api`, `outbox` и `worker` живы; `/healthz` на `8081`, `9192` и `9193` отвечает.
- [ ] `notifyhub_broker_reconnects_total` увеличился, в логах есть `broker connection established`.
- [ ] Очереди и bindings на месте, на `notify.delivery.*` есть consumers.
- [ ] `notifyhub_outbox_pending{job="notifyhub-outbox"}` уменьшается, новые уведомления доходят.
- [ ] Приложения не перезапускались вручную после возврата брокера.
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
curl -s http://localhost:9193/metrics | grep -E '^notifyhub_(delivery_attempts_total|retry_scheduled_total|dlq_total|provider_errors_total)(\{| )'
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
- [ ] `notifyhub_delivery_attempts_total{outcome="transient_error"}` и `notifyhub_provider_errors_total{class="transient"}` перестали расти после восстановления.
- [ ] Ручной requeue и purge не выполнялись.
- [ ] Для `dead` выполнен replay, для `failed` исправлена постоянная причина.

## 7. Replay

### Предусловия

- Применена миграция `000005_replay_audit` с таблицей `replay_audit`. В compose её применяет one-shot сервис `migrate` при `make up`:

```sh
make migrate-status
docker compose --env-file .env -f deploy/docker-compose.yml ps -a migrate
docker exec notifyhub-postgres psql -U notifyhub -d notifyhub -c '\d replay_audit'
```

Если таблицы нет, примените миграции. В compose перезапустите `migrate`, приложения перезапускать не нужно:

```sh
docker compose --env-file .env -f deploy/docker-compose.yml up -d migrate
```

Для локального запуска без compose:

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

Метрика `notifyhub_replay_total{result}` учитывает результаты `success`, `skipped`, `error` и `dry_run`. Она создаётся процессом replay и не скрейпится Prometheus, потому что `cmd/replay` работает как one-shot CLI.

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

## 8. Graceful shutdown и рестарт

В compose задан `stop_grace_period: 20s`, `SHUTDOWN_TIMEOUT` по умолчанию 15s. `docker compose stop <service>` отправляет `SIGTERM` и ждёт завершения, `docker compose restart <service>` делает то же с последующим запуском.

```sh
docker compose --env-file .env -f deploy/docker-compose.yml stop worker
docker compose --env-file .env -f deploy/docker-compose.yml start worker
```

- Worker отменяет consumers, ждёт завершения in-flight обработчиков и закрывает каналы. Неподтверждённые доставки возвращаются в очередь; ack после отменённого контекста не выполняется.
- Outbox завершает текущую пачку, закрывает publisher и останавливает janitor. Неопубликованные строки остаются в PostgreSQL.
- API останавливает gRPC через `GracefulStop` с таймаутом, затем HTTP и metrics, ждёт in-flight запросы и закрывает DB и gateway.
- `make down` останавливает и удаляет контейнеры и сеть, сохраняя volumes. `make down-v` удаляет контейнеры, сеть и volumes, включая PostgreSQL, RabbitMQ, историю Prometheus в `prom_data` и состояние Grafana в `grafana_data`.
- Prometheus и Grafana не влияют на штатное завершение приложений: scraping пассивный, недоступность Prometheus не останавливает доставку. `make down` сохраняет `prom_data` и `grafana_data`, `make down-v` удаляет их.
- `migrate` - one-shot: после применения схемы контейнер завершается. Перезапускать `api`, `outbox` и `worker` из-за миграции не нужно; повторный `docker compose ... up -d migrate` идемпотентен и пишет `no migrations to run`.

### Чек-лист

- [ ] После `stop` контейнер завершился в пределах `stop_grace_period`.
- [ ] В логах worker нет ack после отмены контекста, unacked вернулись в очередь.
- [ ] Outbox завершил текущую пачку, строки не потеряны.
- [ ] API завершился без обрыва in-flight запросов.
- [ ] Для полной очистки использован `make down-v`, для сохранения данных, включая `prom_data` и `grafana_data`, - `make down`.

## 9. Трассировка

`api`, `outbox` и `worker` инициализируют OTel SDK в `internal/observability/tracing.go` и отправляют спаны по OTLP gRPC в Jaeger. `OTEL_EXPORTER_OTLP_ENDPOINT` принимает `host:port` или `http(s)://` URL; пустое значение отключает экспортёр, но W3C propagator и sampling остаются. В compose endpoint равен `jaeger:4317`, в локальном `.env` - `localhost:4317`. `OTEL_SAMPLE_RATIO` задаёт долю корневых trace от `0` до `1`: по умолчанию `1.0` при `APP_ENV=dev` и `0.1` иначе.

### Проверить сервисы и UI

```sh
curl -s http://localhost:16686/api/services | jq -r '.data[]' | grep '^notifyhub-'
docker compose --env-file .env -f deploy/docker-compose.yml ps jaeger api outbox worker
curl -s -o /dev/null -w 'jaeger_ui=%{http_code}\n' http://localhost:16686/
nc -z localhost 4317 && echo otlp=open
```

Ожидаются `notifyhub-api`, `notifyhub-outbox` и `notifyhub-worker` после первых запросов и публикаций. Сервис появляется в Jaeger только после экспорта хотя бы одного спана.

### Сервис отсутствует в Jaeger

1. Проверьте, что процесс жив и создаёт спаны: `/healthz` и `/metrics` на `9191`, `9192` и `9193`.
2. Проверьте `OTEL_EXPORTER_OTLP_ENDPOINT` в окружении процесса. В compose он должен быть `jaeger:4317`, при локальном запуске - `localhost:4317`. Пустое значение отключает экспорт.
3. Проверьте логи процесса. `OpenTelemetry error` означает ошибку экспортёра; `init tracing` - ошибку конфигурации.
4. Проверьте Jaeger и OTLP-порт командами выше. Если Jaeger недоступен, приложение продолжает работать, но спаны теряются.

### Trace не появляется

- `OTEL_SAMPLE_RATIO=0` отключает сэмплирование корневых спанов. Для диагностики поставьте `1.0` и пересоздайте сервис.
- При `ParentBased` решение родителя соблюдается: если клиент прислал несэмплированный `traceparent`, спаны этого trace не экспортируются.
- Запрос должен создавать уведомление; `GET /healthz` и `/readyz` дают другие операции. Ищите `notification.create`; HTTP-спан от otelhttp называется `POST /` и содержит `url.path=/v1/notifications`.
- Увеличьте окно поиска: параметр `lookback` в Jaeger API, по умолчанию UI показывает последний час.
- Проверьте, что запрос дошёл до API: `X-Request-ID` и код `202`, затем строка в `notifications` и `outbox`.

### Цепочка разорвана

```sh
docker exec notifyhub-postgres psql -U notifyhub -d notifyhub -c "
SELECT id, event_type, trace_parent, published_at
FROM outbox
ORDER BY id DESC
LIMIT 5;
"
```

- `trace_parent` заполнен при создании уведомления и является исходным parent. Если он `NULL`, `outbox.publish` начнёт новый trace. Replay создаёт новое событие без `trace_parent`, поэтому после replay trace начинается с `outbox.publish`.
- Relay создаёт `outbox.publish` от сохранённого parent и инжектирует в AMQP header `traceparent` уже контекст этого producer-спана. Header можно посмотреть в DLQ по команде из раздела 2, не выводя тело.
- Worker извлекает `traceparent` из headers и создаёт `worker.deliver`. Если header отсутствует или повреждён, worker начнёт новый trace.
- Retry и DLQ несут контекст текущего `worker.deliver`, при его отсутствии - исходный `traceparent`. TTL и dead-letter сохраняют headers, поэтому цепочка не рвётся на retry.
- Провайдерские спаны `provider.email` и `provider.webhook` являются дочерними к `worker.deliver`; их отсутствие означает, что доставка не дошла до вызова провайдера.

### Экспортёр недоступен

- Приложение не падает: экспортёр создаётся лениво, батчи отправляются асинхронно. При недоступном Jaeger спаны теряются, в логах появляются `OpenTelemetry error`.
- Healthcheck'и и `/readyz` не проверяют Jaeger. Не перезапускайте `api`, `outbox` и `worker` из-за недоступного коллектора.
- Shutdown экспортёра ограничен 5 секундами; при остановке в логах возможен `shutdown tracing`, процесс завершается штатно.
- После восстановления Jaeger новые спаны появляются автоматически. Потерянные за время простоя спаны не восстанавливаются.

### Запросы к Jaeger API

```sh
curl -s http://localhost:16686/api/services | jq -r '.data[]' | grep '^notifyhub-'
curl -s 'http://localhost:16686/api/traces?service=notifyhub-api&operation=notification.create&limit=5&lookback=1h' | jq '.data | length'
curl -s 'http://localhost:16686/api/traces?service=notifyhub-api&operation=notification.create&limit=5&lookback=1h' | jq -r '.data[].traceID'
curl -s 'http://localhost:16686/api/traces?service=notifyhub-api&operation=notification.create&limit=1&lookback=1h' | jq -r '.data[0].spans[] | [.operationName, .spanID, (.references[0].spanID // "-")] | @tsv'
```

Второй запрос возвращает число найденных trace. Третий - их `traceID` для поиска в UI. Четвёртый печатает операции, `spanID` и parent `spanID`. HTTP-спан API в Jaeger называется `POST /`, а путь запроса виден в атрибуте `url.path=/v1/notifications`; в одном trace ожидаются `POST /`, gRPC spans, `notification.create`, `outbox.publish`, `worker.deliver` и `provider.email`/`provider.webhook`.

### Чек-лист

- [ ] `notifyhub-api`, `notifyhub-outbox` и `notifyhub-worker` видны в `/api/services`.
- [ ] `notification.create` находится за последний час.
- [ ] HTTP-спан называется `POST /`, `url.path=/v1/notifications`.
- [ ] В trace есть `outbox.publish`, `worker.deliver` и провайдерский спан.
- [ ] `trace_parent` в outbox заполнен для новых уведомлений.
- [ ] `OTEL_SAMPLE_RATIO` не равен `0`, если нужен полный trace.
- [ ] Логи не содержат `OpenTelemetry error` при работающем Jaeger.
- [ ] После простоя Jaeger новые спаны появляются без рестарта приложений.
