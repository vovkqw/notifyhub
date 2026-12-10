# NotifyHub - RUNBOOK

Операции локального стенда. Команды выполняются из корня репозитория.
`make up` поднимает compose-стек: PostgreSQL, RabbitMQ, MailHog, Jaeger,
Prometheus, Grafana, `migrate`, `api`, `outbox` и `worker`.

## Быстрая диагностика

```sh
docker compose --env-file .env -f deploy/docker-compose.yml ps
curl -fsS http://localhost:8081/healthz
curl -s -o /dev/null -w 'readyz=%{http_code}\n' http://localhost:8081/readyz
curl -fsS http://localhost:9191/metrics >/dev/null && echo api_metrics=ok
curl -fsS http://localhost:9192/healthz && echo outbox_ok
curl -fsS http://localhost:9193/healthz && echo worker_ok
```

`/readyz` проверяет только PostgreSQL и не проверяет RabbitMQ. Healthcheck
контейнеров также проверяет процесс, а не брокер.

Очереди и consumers:

```sh
docker exec notifyhub-rabbitmq rabbitmqctl -q list_queues name messages consumers |
  grep '^notify\.'
```

Метрики RabbitMQ:

```sh
curl -s http://localhost:15692/metrics |
  grep -E '^rabbitmq_(queue_messages_ready|queue_messages_unacked|queue_consumers|connections)'
```

Prometheus:

```sh
curl -s http://localhost:9090/api/v1/targets |
  jq -r '.data.activeTargets[] | [.labels.job, .health] | @tsv'
```

## 1. DLQ

DLQ: `notify.dlq.email` и `notify.dlq.webhook`. Посмотреть очереди и сообщения:

```sh
docker exec notifyhub-rabbitmq rabbitmqctl -q list_queues name messages consumers |
  grep 'dlq'
docker exec notifyhub-rabbitmq rabbitmqctl -q list_queues name messages messages_ready messages_unacknowledged consumers
```

Метаданные сообщения в Management UI: `http://localhost:15672` -> Queues ->
DLQ -> Get messages -> `Reject requeue true`. Не копируйте тела и секреты в
тикеты.

Проверить статус уведомления:

```sh
curl -s http://localhost:8081/v1/notifications/<id> \
  -H 'X-API-Key: dev-api-key-change-me-123456' |
  jq '{status:.notification.status, attempts:.notification.attempts}'
```

Причины: `permanent_error` (4xx, SSRF, invalid payload/template/endpoint),
`transient_error` после 5 попыток, poison-сообщение. Починить причину,
затем replay.

## 2. Backlog и consumers

Симптомы: растут `messages_ready`/`messages_unacknowledged` в
`notify.delivery.*`, при этом API продолжает отвечать.

```sh
docker exec notifyhub-rabbitmq rabbitmqctl -q list_queues name messages consumers |
  grep '^notify\.delivery'
curl -s http://localhost:15692/metrics |
  grep -E '^rabbitmq_queue_(messages_ready|consumers)'
```

Проверить worker и его метрики:

```sh
curl -fsS http://localhost:9193/healthz
curl -s http://localhost:9193/metrics | grep -E '^notifyhub_worker_in_flight'
docker compose --env-file .env -f deploy/docker-compose.yml logs --tail=100 worker
```

Если consumers = 0, worker не подключён или упал. Если consumers есть, но
очередь растёт, смотрите provider latency, `notifyhub_delivery_attempts_total`
и `notifyhub_retry_scheduled_total`. Не увеличивайте `WORKER_PREFETCH`
вслепую: текущий worker использует prefetch 1, а `WORKER_CONCURRENCY` задаёт
число consumer'ов.

## 3. Отставание outbox

Outbox lag виден по `notifyhub_outbox_pending`,
`notifyhub_outbox_oldest_age_seconds` и SQL:

```sh
curl -s http://localhost:9192/metrics |
  grep -E '^notifyhub_outbox_(pending|oldest_age_seconds|published_total)'

docker exec notifyhub-postgres psql -U notifyhub -d notifyhub -c "
SELECT count(*) AS pending
FROM outbox WHERE published_at IS NULL;

SELECT id, event_type, attempts, available_at,
       extract(epoch FROM now() - available_at)::int AS age_seconds,
       left(last_error, 200) AS last_error
FROM outbox
WHERE published_at IS NULL
ORDER BY available_at
LIMIT 20;
"
```

Pending включает claimed и ещё не наступившие по `available_at` события;
`oldest_age_seconds` считается только по готовым. Если растёт `attempts` и
`last_error`, relay не может опубликовать: проверьте RabbitMQ, publisher
confirm и логи outbox.

```sh
docker compose --env-file .env -f deploy/docker-compose.yml logs --tail=100 outbox
curl -s http://localhost:9192/metrics | grep '^notifyhub_broker_'
```

Не удаляйте строки outbox и не выставляйте `published_at` вручную.

## 4. RabbitMQ недоступен

API продолжает принимать create: событие остаётся в outbox. `/readyz`
проверяет только PostgreSQL и может отвечать `200`.

```sh
docker exec notifyhub-rabbitmq rabbitmq-diagnostics -q ping
docker compose --env-file .env -f deploy/docker-compose.yml ps
docker compose --env-file .env -f deploy/docker-compose.yml logs --tail=100 outbox worker
curl -fsS http://localhost:9192/healthz
curl -fsS http://localhost:9193/healthz
```

После восстановления RabbitMQ `broker.Manager` переподключается с backoff
1s…30s, заново объявляет топологию и запускает consumers. Outbox публикует
накопленные события. Проверка:

```sh
docker exec notifyhub-rabbitmq rabbitmqctl -q list_queues name messages consumers |
  grep '^notify\.'
curl -s http://localhost:9192/metrics | grep '^notifyhub_broker_reconnects_total'
curl -s http://localhost:9193/metrics | grep '^notifyhub_broker_reconnects_total'
```

Не перезапускайте приложения без необходимости: они переживают reconnect.
Если volume RabbitMQ потерян, неподтверждённые сообщения не восстановятся;
outbox-строки при этом остаются в PostgreSQL.

## 5. Провайдер недоступен

Email: MailHog `http://localhost:8025`, SMTP `localhost:1025`. Webhook:
provider status, timeout, redirect и SSRF.

```sh
curl -s http://localhost:8025/api/v2/messages | jq '.total'
curl -s http://localhost:9193/metrics |
  grep -E '^notifyhub_(delivery_attempts_total|provider_errors_total|retry_scheduled_total|dlq_total)'
docker compose --env-file .env -f deploy/docker-compose.yml logs --tail=100 worker
```

Transient: 408/425/429/5xx, timeout, DNS/socket - уходит в retry.
Permanent: остальные 4xx, SSRF, redirect, invalid message/template/endpoint -
`failed` и DLQ. После восстановления провайдера можно replay DLQ.

## 6. Replay

Dry-run не меняет БД и возвращает сообщения в DLQ:

```sh
make replay ARGS='--channel email --limit 10 --dry-run'
```

Фактический replay требует `--yes`; `--reason` попадает в `replay_audit`:

```sh
make replay ARGS='--channel email --limit 10 --notification <id> --reason "provider recovered" --yes'
```

`--limit` - 1…1000. Replay создаёт новое outbox-событие с новым delivery ID
и переводит уведомление в `pending`. Worker можно не останавливать.
Проверка:

```sh
docker exec notifyhub-rabbitmq rabbitmqctl -q list_queues name messages consumers |
  grep '^notify\.dlq'
curl -s http://localhost:8081/v1/notifications/<id> \
  -H 'X-API-Key: dev-api-key-change-me-123456' | jq '.notification.status'
docker exec notifyhub-postgres psql -U notifyhub -d notifyhub -c \
  "SELECT notification_id, original_message_id, new_message_id, actor, reason FROM replay_audit ORDER BY id DESC LIMIT 5;"
```

Если replay пропущен, сообщение подтверждено, но статус неверный; смотрите
`replay_audit` и логи `notifyhub-replay`.

## 7. Graceful shutdown

`make down` сохраняет volumes; `make down-v` удаляет их. `SHUTDOWN_TIMEOUT`
по умолчанию 15s, `stop_grace_period` compose - 20s. API завершает gRPC и
HTTP, worker возвращает unacked, outbox завершает текущую пачку. После
рестарта проверьте очереди и `notifyhub_outbox_pending`.

Полные детали очередей и provider-политик: [QUEUES.md](QUEUES.md),
[WEBHOOK.md](WEBHOOK.md), [EMAIL.md](EMAIL.md).
