[![CI](https://github.com/vovkqw/notifyhub/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/vovkqw/notifyhub/actions/workflows/ci.yml)

# NotifyHub

Сервис асинхронной доставки email и webhook-уведомлений.

## Что уже есть

`make up` собирает и поднимает полный локальный стек в Docker Compose: PostgreSQL, RabbitMQ, MailHog, Jaeger, Prometheus, Grafana, one-shot `migrate`, `api`, `outbox` и `worker`, и ждёт готовности сервисов. API создаёт пул соединений с PostgreSQL без проверки при старте. Публичный HTTP-сервер на `:8081` отдаёт REST gateway `/v1/*`, `GET /healthz` и `GET /readyz`; отдельный сервер на `:9191` отдаёт `/metrics` и `/healthz`. gRPC-сервер на `:50051` предоставляет health-сервис и бизнес-сервисы. Prometheus на `:9090` скрейпит метрики приложений и RabbitMQ, Grafana на `:3000` показывает провижиненный dashboard.

REST gateway передаёт запросы в gRPC. Ошибки REST возвращаются как `application/problem+json` с полями `status`, `detail`, `reason` и `request_id`. В ответе есть `X-Request-ID`: значение берётся из запроса или генерируется. Rate limit для `/v1/*` - 100 rps, burst 200, in-memory на каждый инстанс: при нескольких инстансах лимит действует отдельно в каждом.

`/readyz` проверяет только PostgreSQL запросом `SELECT 1` с таймаутом 500 мс и возвращает `503`, если база недоступна; RabbitMQ не проверяется. `/metrics` API не смонтирован на публичном порту `:8081` и доступен только на `:9191`.

`POST /v1/notifications` реализован: создаёт email- или webhook-уведомление и возвращает `202 Accepted` с идентификатором. `GET /v1/notifications/{id}` возвращает уведомление и историю попыток по возрастанию `attempt_no`, `GET /v1/notifications` - страницу списка с фильтрами по статусу и каналу, `POST /v1/notifications/{id}/cancel` отменяет уведомление, которое ещё не доставлено. Методы управления webhook-endpoint'ами реализованы: `POST /v1/webhook-endpoints` создаёт endpoint и один раз возвращает секрет, `GET /v1/webhook-endpoints` возвращает список без секретов, `POST /v1/webhook-endpoints/{id}/disable` выключает endpoint.

При `APP_ENV=dev` и `GRPC_REFLECTION=true` на gRPC-сервере включён reflection.

## Replay из DLQ

Dry-run показывает план и возвращает сообщения в DLQ, не меняя БД:

```sh
make replay ARGS='--channel email --limit 10 --dry-run'
```

Фактический replay требует `--yes`; `--reason` попадает в audit:

```sh
make replay ARGS='--channel email --limit 10 --notification <id> --reason "provider recovered" --yes'
```

`--limit` задаёт максимум обработанных сообщений (по умолчанию 10, от 1 до 1000). Worker можно не останавливать.

## Гарантии доставки

Доставка at-least-once, не exactly-once. `message_id` из outbox - это delivery ID: он не меняется через retry и DLQ. Email `Message-ID` имеет вид `<delivery-id@notifyhub.local>`, webhook передаёт тот же ID в `X-NotifyHub-Delivery`.

Если провайдер принял отправку, а процесс упал до commit результата, сообщение будет отправлено повторно с тем же delivery ID. Получатель дедуплицирует по этому ID: для webhook - по заголовку, для email - по `Message-ID`. Replay из DLQ осознанно создаёт новый delivery ID.

Демо-приёмник `tools/webhook-receiver` дедуплицирует подписанные запросы по `X-NotifyHub-Delivery`: хранит in-memory map, где ключ - delivery ID, значение - последний сконфигурированный `STATUS`; TTL 1 час, максимум 10000 записей, при переполнении вытесняется самая старая. Повтор сразу получает `200` без задержки и обработки, даже если первый ответ был `4xx`/`5xx`; тело, секрет и подпись в логи не попадают.

Сбор метрик пассивный: недоступность Prometheus или Grafana не останавливает `api`, `outbox` и `worker` и не меняет at-least-once доставку. Потеря истории `prom_data` влияет только на графики и запросы, но не на очереди, PostgreSQL или доставленные уведомления.

## Тесты и coverage

Unit-тесты не требуют Docker: `make test` запускает `go test ./...`, `make test-race` - `go test -race -count=1 ./...`.

Интеграционные тесты помечены build-тегом `integration` и запускаются через `make test-integration`. Они сами поднимают PostgreSQL, RabbitMQ и MailHog в testcontainers, применяют миграции к чистой базе и не используют локальный compose. Контейнеры изолированы по пакетам, queue/notification имена уникальны внутри теста. Если в CI недоступен Ryuk, запускайте `TESTCONTAINERS_RYUK_DISABLED=true make test-integration`.

`make e2e` запускает полный сценарий на чистом compose-стеке через `deploy/docker-compose.e2e.yml`: email в MailHog, webhook с HMAC, retry 500 → 200, DLQ → replay, cancel и idempotency. Скрипт начинает с `down -v`, использует polling вместо фиксированных пауз, при ошибке печатает логи контейнеров и удаляет стек. Успешный прогон оставляет стек запущенным для осмотра.

CI workflow и требуемые branch protection checks описаны в [docs/CI.md](docs/CI.md).

Нагрузочные замеры запускаются через `make bench ARGS=create|outbox|worker|backpressure|soak|all`. Для ghz: `go install github.com/bojand/ghz/cmd/ghz@v0.121.0`. Результаты и команды воспроизведения лежат в `bench/results.txt`.

`make coverage` запускает unit-тесты с race detector, пишет `coverage.out` и проверяет пороги:

- domain: `internal/notification`, `internal/worker`, `internal/webhook`, `internal/secretbox`, `internal/template` - не ниже 80%;
- overall: все остальные пакеты без `cmd`, `gen`, `internal/store`, `tools` и `migrations` - не ниже 65%.

Подробный отчёт: `go tool cover -func=coverage.out`.

## Требования

Go 1.27, Docker Desktop с Docker Compose, GNU make.

## Быстрый старт

```sh
cp .env.example .env
make up
make ps
```

`make up` выполняет `docker compose --env-file .env -f deploy/docker-compose.yml up -d --build --wait`: собирает образы, поднимает инфраструктуру, one-shot `migrate`, `api`, `outbox` и `worker`, затем ждёт готовности сервисов. Тот же запуск без make:

```sh
docker compose --env-file .env -f deploy/docker-compose.yml up -d --build --wait
```

Команда без `--build --wait` тоже запускает тот же стек; эти флаги добавляют пересборку и ожидание healthy. `make ps` показывает статус. `migrate` завершается с кодом 0, `api`, `outbox` и `worker` должны быть healthy. API доступен на `http://localhost:8081`, Prometheus - на `http://localhost:9090`, Grafana - на `http://localhost:3000` (локальные `admin`/`admin` из `.env`).

### Локальный запуск без compose

Альтернатива для разработки: инфраструктура в compose, процессы через `go run`. Если полный стек уже запущен, сначала выполните `make down`, чтобы освободить порты. `.env` автоматически не загружается; в нём указаны локальные адреса `localhost` для запуска вне compose.

```sh
cp .env.example .env
docker compose --env-file .env -f deploy/docker-compose.yml up -d postgres rabbitmq mailhog jaeger
set -a; . ./.env; set +a
go run ./cmd/api
```

HTTP слушает `:8081`, gRPC - `:50051`, метрики - `:9191`. Переменные в `.env.example` предназначены только для локальной разработки.

Отдельный процесс relay публикует outbox в RabbitMQ:

```sh
set -a; . ./.env; set +a
METRICS_ADDR=:9192 go run ./cmd/outbox
```

При запуске рядом с API задайте outbox другой `METRICS_ADDR`, чтобы не конфликтовать за порт. `SIGTERM` завершает relay после текущей пачки; janitor раз в минуту очищает зависшие claim и устаревшие записи.

Отдельный процесс worker забирает доставки из очередей email и webhook:

```sh
set -a; . ./.env; set +a
METRICS_ADDR=:9193 go run ./cmd/worker
```

`WORKER_CONCURRENCY` задаёт число независимых потребителей на каждый канал. `RETRY_DELAYS` задаёт задержки повторов, по умолчанию `5s,30s,2m,10m`; максимум попыток - число задержек плюс одна, по умолчанию 5. Временные ошибки публикуются в TTL-очереди `notify.retry.*` и затем возвращаются в `notify.delivery.*`, постоянные ошибки и исчерпание попыток - в DLQ `notify.dlq.*`. Временная ошибка до исчерпания попыток переводит уведомление в `retrying`, постоянная - в `failed`, исчерпание попыток - в `dead`. Горячего requeue нет: `SaveResult` и статус фиксируются до публикации retry/DLQ, ack - после неё. `SIGTERM` прекращает приём новых доставок; неподтверждённые сообщения возвращаются в очередь после закрытия каналов потребителей.

### Docker-образы

Корневой `Dockerfile` содержит targets `api`, `outbox`, `worker`, `migrate` и `replay`. Runtime-стадии - distroless static nonroot (UID 65532), без shell. Бинарники статические (`CGO_ENABLED=0`), собраны с `-s -w`; в образы `api`, `outbox`, `worker` и `replay` скопированы CA-сертификаты. Linux-бинарники занимают около 9.5-29 MB.

`.dockerignore` исключает `.env` и другие секреты, `bin`, `docs`, `deploy`, `bench`, `scripts` и `README.md`.

### Compose: сервисы, порты и healthchecks

Compose включает `postgres`, `rabbitmq`, `mailhog`, `jaeger`, `prometheus`, `grafana`, one-shot `migrate`, `api`, `outbox` и `worker`; `webhook-receiver` запускается только с профилем `demo`.

Внутри сети compose переопределяет адреса: `DATABASE_URL` указывает на `postgres:5432`, `RABBITMQ_URL` - на `rabbitmq:5672`, `SMTP_ADDR` - на `mailhog:1025`, OTLP - на `jaeger:4317`. В `.env` остаются локальные host-адреса для запуска без compose.

Опубликованы порты API HTTP `8081`, gRPC `50051`, метрик API `9191`, outbox `9192`, worker `9193`, Prometheus `9090` и Grafana `3000`. Внутри контейнеров метрики слушают `9091`, `9092` и `9093`; host-порты `9191`-`9193` проброшены на них.

Healthcheck'и используют бинарные флаги: `/api -healthcheck` проверяет `HTTP_ADDR` и `/healthz`; `/outbox -healthcheck` и `/worker -healthcheck` проверяют `METRICS_ADDR` и `/healthz`. Metrics mux отдаёт `/metrics` и `/healthz`. Для контейнеров задан `stop_grace_period: 20s`, `SHUTDOWN_TIMEOUT` по умолчанию 15s.

Миграции выполняет one-shot сервис `migrate`, в entrypoint приложений их нет. Повторный `make up` или `docker compose ... up -d migrate` идемпотентен: goose видит применённую схему и пишет `no migrations to run`. Схема применяется один раз, перезапускать приложения из-за миграции не нужно.

## Переподключение и shutdown

`internal/broker/reconnect.go` содержит `Manager`, который владеет dial, заново объявляет топологию на каждом соединении, запускает per-connection handler и следит за `NotifyClose`. Backoff растёт с 1s до 30s с джиттером, после восстановления связи handler запускается снова.

- Worker handler на каждое соединение создаёт publisher и `WORKER_CONCURRENCY` consumers на канал; outbox handler создаёт publisher и relay. Janitor продолжает работу во время обрыва связи.
- Publisher существует в рамках соединения: при потере связи старый publisher и channel закрываются, после reconnect создаётся новый.
- Неопубликованные строки outbox остаются в PostgreSQL и публикуются после reconnect. Неподтверждённые доставки остаются в очередях или возвращаются в них.
- API по `SIGTERM` останавливает gRPC через `GracefulStop` с таймаутом, затем HTTP и metrics, ждёт in-flight запросы и закрывает DB и gateway.
- Worker по `SIGTERM` отменяет consumers, ждёт завершения, закрывает каналы; unacked доставки возвращаются в очередь. Ack после отменённого контекста не выполняется.
- Outbox по `SIGTERM` завершает текущую пачку, закрывает publisher и останавливает janitor. Строки outbox не теряются.
- Метрика `notifyhub_broker_reconnects_total` считает успешные переподключения.

## Трассировка

`api`, `outbox` и `worker` инициализируют OpenTelemetry SDK в `internal/observability/tracing.go` и экспортируют спаны по OTLP gRPC в Jaeger. Resource содержит `service.name` (`notifyhub-api`, `notifyhub-outbox`, `notifyhub-worker`), `service.version` и `deployment.environment`. Jaeger UI - `http://localhost:16686`, OTLP gRPC - `localhost:4317`.

`OTEL_EXPORTER_OTLP_ENDPOINT` принимает `host:port` или `http(s)://` URL. Пустое значение отключает экспортёр, но propagator и sampling продолжают работать. В compose endpoint переопределён на `jaeger:4317`, локальный `.env` использует `localhost:4317`. `OTEL_SAMPLE_RATIO` принимает значение от `0` до `1`: по умолчанию `1.0` при `APP_ENV=dev` и `0.1` иначе; используется `ParentBased(TraceIDRatioBased)`, решение принимается на корневом спане, родительское решение соблюдается.

Один trace проходит путь: HTTP-спан `POST /` (`url.path=/v1/notifications`) -> gRPC client -> gRPC server -> `notification.create` -> `trace_parent` в outbox -> `outbox.publish` -> AMQP `traceparent` -> `worker.deliver` -> `provider.email` или `provider.webhook`. `traceparent` сохраняется в outbox и передаётся в AMQP headers через AMQP carrier; retry и DLQ используют контекст текущего worker-спана с fallback на исходный.

Прикладные атрибуты спанов - только безопасные метаданные: `notification.channel`, `notification.id`, `delivery.channel`, `delivery.attempt`, `delivery.message_id`, `messaging.system`, `messaging.destination.name`, `messaging.destination.routing_key`, `outbox.id`, `outbox.event_type`, `smtp.status_code`, `http.response.status_code`, `server.address`, `server.port`. Прикладные спаны не добавляют email, payload, тело, секреты и подписи; `provider.webhook` не содержит path и query URL, а `provider.email` - адрес, тему и тело письма. HTTP-спан `POST /` от otelhttp может содержать стандартные атрибуты запроса, включая `url.path` (для создания уведомления - `/v1/notifications`), `user_agent.original` и сетевые адреса. Ошибки провайдеров дают статус Error с очищенным сообщением только из класса и статуса. `notification.create`, `outbox.publish` и `worker.deliver` при ошибке также получают статус Error; для poison-доставки worker пишет `poison delivery`.

Экспортёр создаётся лениво и работает асинхронно: недоступность Jaeger не роняет приложение, спаны теряются, ошибки пишутся в лог. Shutdown экспортёра ограничен 5 секундами.

```sh
curl -s http://localhost:16686/api/services | jq -r '.data[]' | grep '^notifyhub-'
curl -s 'http://localhost:16686/api/traces?service=notifyhub-api&operation=notification.create&limit=5&lookback=1h' | jq '.data | length'
```

## Метрики и Prometheus

`internal/observability/metrics.go` содержит одну структуру `Metrics` и один приватный `prometheus.Registry` на процесс. Коллекторы создаются конструктором без `promauto` и без глобального `prometheus.DefaultRegisterer`; в реестр также входят Go- и process-коллекторы. `metrics.Handler()` отдаёт реестр через `promhttp.HandlerFor`.

`api`, `outbox` и `worker` поднимают `/metrics` и `/healthz` на `METRICS_ADDR`: внутри compose это `:9091`, `:9092` и `:9093`, наружу опубликованы `9191`, `9192` и `9193`. Публичный API на `:8081` по-прежнему не отдаёт `/metrics`; метрики доступны только на отдельных metrics-портах.

Compose включает `prom/prometheus:v3.5.0` и `grafana/grafana:11.5.0`. Prometheus доступен на `http://localhost:9090`, скрейпит приложения и RabbitMQ каждые 5 секунд, вычисляет правила каждые 10 секунд и хранит данные 7 дней в volume `prom_data`. Jobs: `prometheus`, `notifyhub-api` (`api:9091`), `notifyhub-outbox` (`outbox:9092`), `notifyhub-worker` (`worker:9093`) и `rabbitmq` (`rabbitmq:15692`). `make down-v` удаляет `prom_data` и `grafana_data` вместе с остальными volumes.

Grafana получает datasource `prometheus` и dashboard через provisioning из `deploy/grafana/provisioning`; JSON лежит в `deploy/grafana/dashboards/notifyhub.json`. Dashboard `NotifyHub Overview` содержит RPS, error rate, latency p50/p95/p99, retry/DLQ, глубину очередей и consumers, outbox lag и in-flight. Переменные `channel` и `interval` задаются в самом dashboard, ручные настройки после `make up` не нужны.

Alert rules лежат в `deploy/prometheus/alerts.yml`: `NotifyHubDLQNotEmpty`, `NotifyHubOutboxLag`, `NotifyHubDeliveryErrorRate`, `NotifyHubQueueBacklog`, `NotifyHubNoConsumers` и `NotifyHubReconnectStorm`. Состояние правил и сработавшие алерты видны в Prometheus UI на `/alerts`.

Метрики приложений имеют префикс `notifyhub_`, RabbitMQ отдаёт имена plugin без префикса:

- API: `notifyhub_grpc_requests_total{method,code}`, `notifyhub_grpc_request_duration_seconds{method}`, `notifyhub_http_requests_total{method,code}`, `notifyhub_http_request_duration_seconds{method}`, `notifyhub_notifications_created_total{channel,status}`, `notifyhub_idempotency_requests_total{result="hit|miss|conflict"}`, `notifyhub_rate_limited_total`.
- Outbox: `notifyhub_outbox_pending`, `notifyhub_outbox_oldest_age_seconds`, `notifyhub_outbox_published_total{result}`.
- Worker: `notifyhub_delivery_attempts_total{channel,outcome}`, `notifyhub_delivery_duration_seconds{channel}`, `notifyhub_retry_scheduled_total{channel}`, `notifyhub_dlq_total{channel}`, `notifyhub_worker_in_flight{channel}`, `notifyhub_worker_duplicate_total{channel}`, `notifyhub_provider_errors_total{channel,class}`, `notifyhub_worker_panic_total`.
- Broker: `notifyhub_broker_reconnects_total`, `notifyhub_broker_publish_total{result}`, `notifyhub_broker_consume_total{result}`.
- Replay: `notifyhub_replay_total{result}`. Метрика создаётся процессом `cmd/replay`; это one-shot CLI, Prometheus его не скрейпит.
- RabbitMQ plugin: `rabbitmq_queue_messages_ready`, `rabbitmq_queue_messages_unacked`, `rabbitmq_queue_consumers`, `rabbitmq_connections`. Per-object metrics включены, поэтому у queue-метрик есть label `queue`; агрегируйте их через `sum`/`max` и фильтруйте по `queue=~"notify\\.delivery\\..*"` или `notify\\.dlq\\..*`.

`notifyhub_notifications_created_total` увеличивается только при фактическом создании уведомления; повтор с тем же ключом даёт `notifyhub_idempotency_requests_total{result="hit"}`, конфликт - `result="conflict"`, а `notifyhub_rate_limited_total` считает запросы, отклонённые с `429`.

Гистограммы используют границы от `5ms` до `30s`. Метки ограничены `method`, `code`, `channel`, `status`, `result`, `outcome` и `class`; notification/message ID, email, payload, текст ошибки и URL в метки не попадают.

Так как `api`, `outbox` и `worker` собирают один и тот же центральный реестр, скалярные gauge существуют во всех этих процессах. Для outbox gauge используйте `job="notifyhub-outbox"`, для `notifyhub_worker_in_flight` - `job="notifyhub-worker"`. Серии `CounterVec` появляются только после первого использования: пустой результат запроса сразу после старта нормален. Отдельный reporter обновляет outbox gauge раз в 5 секунд независимо от relay и соединения с RabbitMQ, поэтому `notifyhub_outbox_oldest_age_seconds` растёт и при недоступном брокере.

`/metrics` и `/healthz` не имеют аутентификации и рассчитаны на локальный compose-стенд; не публикуйте эти порты и Prometheus наружу.

Проверка targets, метрик и конфига:

```sh
curl -s http://localhost:9090/api/v1/targets | jq -r '.data.activeTargets[] | [.labels.job, .health] | @tsv'
curl -sG http://localhost:9090/api/v1/query --data-urlencode 'query=notifyhub_outbox_pending{job="notifyhub-outbox"}' | jq -r '.data.result[] | [.metric.job, .value[1]] | @tsv'
docker exec notifyhub-prometheus promtool check config /etc/prometheus/prometheus.yml
curl -s http://localhost:9191/metrics | docker exec -i notifyhub-prometheus promtool check metrics
```

Ожидаются `up` для пяти targets и нулевое или близкое к нулю значение `notifyhub_outbox_pending` на рабочем стенде.

## Порты

| Сервис | Адрес |
|---|---|
| PostgreSQL | `localhost:5433`, база и пользователь `notifyhub`, пароль из `.env` |
| RabbitMQ AMQP | `localhost:5672` |
| RabbitMQ Management UI | `http://localhost:15672` |
| RabbitMQ metrics | `http://localhost:15692/metrics` |
| MailHog SMTP | `localhost:1025` |
| MailHog UI и API | `http://localhost:8025` |
| Jaeger UI | `http://localhost:16686` |
| Prometheus | `http://localhost:9090`, API `/api/v1/*`, UI `/alerts` |
| Grafana | `http://localhost:3000`, локальные `admin`/`admin` из `.env` |
| OTLP gRPC | `localhost:4317` |
| OTLP HTTP | `localhost:4318` |
| API (HTTP) | `http://localhost:8081`, REST `/v1/*`, `GET /healthz`, `GET /readyz` |
| API metrics | `http://localhost:9191/metrics`, `GET /healthz` |
| Outbox metrics | `http://localhost:9192/metrics`, `GET /healthz` |
| Worker metrics | `http://localhost:9193/metrics`, `GET /healthz` |
| gRPC | `localhost:50051` |

Порты `8081`, `50051`, `9191`, `9192` и `9193` публикуют app-сервисы compose, `9090` - Prometheus, `3000` - Grafana. Prometheus скрейпит `/metrics` приложений и RabbitMQ plugin; Grafana читает только Prometheus.

## Проверка HTTP

```sh
curl -i http://localhost:8081/healthz
curl -i http://localhost:8081/readyz
curl -s http://localhost:9191/metrics
curl -fsS http://localhost:9192/healthz
curl -fsS http://localhost:9193/healthz
```

`/healthz` возвращает `200`, пока процесс жив. `/readyz` возвращает `200` при доступной PostgreSQL и `503` при ошибке подключения к ней. Метрики API отдаются только на `:9191`, outbox - на `:9192`, worker - на `:9193`; на этих же портах доступен `/healthz`.

## Создание уведомления

`POST /v1/notifications` требует `X-API-Key` и `Idempotency-Key` (заголовок или поле `idempotency_key` в теле). Для email-шаблона `welcome` доступен seed из миграций:

```sh
curl -i -X POST http://localhost:8081/v1/notifications \
  -H 'Content-Type: application/json' \
  -H 'X-API-Key: dev-api-key-change-me-123456' \
  -H 'Idempotency-Key: welcome-user-1' \
  -d '{
    "email": {"address": "user@example.com"},
    "template": "welcome",
    "data": {"name": "User"}
  }'
```

Ответ - `202 Accepted` с объектом `notification`, включая `id`, канал, статус и данные. Повтор запроса с тем же ключом и тем же телом возвращает тот же `id` без создания нового уведомления. Если ключ совпадает, а тело отличается, возвращается `409 Conflict` с `reason: IDEMPOTENCY_CONFLICT`.

## Чтение и отмена уведомлений

`GET /v1/notifications/{id}` возвращает уведомление и массив `attempts`, отсортированный по `attempt_no`:

```sh
curl -i http://localhost:8081/v1/notifications/<id> \
  -H 'X-API-Key: dev-api-key-change-me-123456'
```

`GET /v1/notifications` возвращает страницу списка без `attempts`. `page_size=0` означает размер по умолчанию (20), ненулевой `page_size` должен быть от 1 до 100. `status` и `channel` принимают имена enum (`STATUS_PENDING`, `CHANNEL_EMAIL` и т.п.); `STATUS_UNSPECIFIED` и `CHANNEL_UNSPECIFIED` означают отсутствие фильтра:

```sh
curl -i 'http://localhost:8081/v1/notifications?page_size=2' \
  -H 'X-API-Key: dev-api-key-change-me-123456'

curl -i 'http://localhost:8081/v1/notifications?page_size=2&page_token=<next_page_token>' \
  -H 'X-API-Key: dev-api-key-change-me-123456'

curl -i 'http://localhost:8081/v1/notifications?status=STATUS_PENDING&channel=CHANNEL_EMAIL' \
  -H 'X-API-Key: dev-api-key-change-me-123456'
```

Ответ содержит `notifications` и `next_page_token`; пустой `next_page_token` означает последнюю страницу.

`POST /v1/notifications/{id}/cancel` переводит уведомление из `pending`, `scheduled` или `retrying` в `canceled`:

```sh
curl -i -X POST http://localhost:8081/v1/notifications/<id>/cancel \
  -H 'X-API-Key: dev-api-key-change-me-123456'
```

Успешная отмена возвращает `200` с обновлённым `notification`. Для несуществующего `id` возвращается `404`, для уведомления в терминальном статусе - `412` с `reason: INVALID_STATE`, для некорректного `id`, `page_token` или `page_size` - `400` с `reason: INVALID_ARGUMENT`.

## Webhook-endpoint'ы

`POST /v1/webhook-endpoints` принимает URL и возвращает `201 Created` с объектом `endpoint` и полем `secret`. Секрет подписи возвращается только в этом ответе, повторно получить его нельзя. URL должен использовать схему `http` или `https`, содержать ASCII-хост без userinfo и иметь длину от 8 до 2048 символов:

```sh
curl -i -X POST http://localhost:8081/v1/webhook-endpoints \
  -H 'Content-Type: application/json' \
  -H 'X-API-Key: dev-api-key-change-me-123456' \
  -d '{"url": "https://example.com/hooks/notify"}'
```

`GET /v1/webhook-endpoints` возвращает все endpoint'ы без секретов:

```sh
curl -i http://localhost:8081/v1/webhook-endpoints \
  -H 'X-API-Key: dev-api-key-change-me-123456'
```

`POST /v1/webhook-endpoints/{id}/disable` идемпотентно выключает endpoint и возвращает `200` с обновлённым объектом:

```sh
curl -i -X POST http://localhost:8081/v1/webhook-endpoints/<id>/disable \
  -H 'X-API-Key: dev-api-key-change-me-123456'
```

Некорректный URL возвращает `400` с `reason: INVALID_ARGUMENT`. После 100 endpoint'ов создание возвращает `429` с `reason: ENDPOINT_LIMIT`. Для несуществующего `id` при выключении возвращается `404`.

## Проверка gRPC

Health-сервис доступен без API-ключа:

```sh
grpcurl -plaintext localhost:50051 grpc.health.v1.Health/Check
```

Бизнес-RPC требуют заголовок `x-api-key`. При включённом reflection список сервисов можно получить командой `grpcurl -plaintext localhost:50051 list`.

## Миграции

```sh
make migrate-up
make migrate-down
make migrate-status
make migrate-version
```

В compose миграции применяет one-shot сервис `migrate` при `make up`; в entrypoint приложений миграций нет. Повторный `make up` или `docker compose --env-file .env -f deploy/docker-compose.yml up -d migrate` идемпотентен: goose пишет `no migrations to run`, схема остаётся применённой один раз. Перезапускать `api`, `outbox` и `worker` из-за миграции не нужно.

Для локального запуска миграции встроены в `cmd/migrate`; `DATABASE_URL` берётся из `.env`. `make migrate-down` откатывает все миграции. Повторный `make migrate-up` не падает.

## Остановка

```sh
make down
make down-v
```

`make down` останавливает и удаляет контейнеры и сеть, сохраняя volumes с данными. `make down-v` удаляет контейнеры, сеть и volumes, включая историю Prometheus в `prom_data` и состояние Grafana в `grafana_data`. `make down -v` не работает: GNU make перехватывает `-v` как свой флаг; используйте `make down-v`.

`make sqlc` генерирует typed-запросы из `internal/store/queries`, `make proto` проверяет proto-контракты и генерирует код в `gen`. Документация: [SPEC.md](docs/SPEC.md), [DECISIONS.md](docs/DECISIONS.md), [RUNBOOK.md](docs/RUNBOOK.md), [QUEUES.md](docs/QUEUES.md), [EMAIL.md](docs/EMAIL.md), [WEBHOOK.md](docs/WEBHOOK.md).
