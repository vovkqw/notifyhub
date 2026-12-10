# NotifyHub - DECISIONS

Тринадцать решений, которые определяют v1. Формат: контекст, решение, альтернативы, последствия.

## ADR-1. gRPC + grpc-gateway

**Контекст.** Нужен один контракт для Go-клиентов, curl и будущих интеграций.

**Решение.** Proto-first: gRPC на `:50051` - источник истины, REST на `:8081` генерируется через grpc-gateway v2. Ручного REST-слоя нет.

**Альтернативы.** REST-only; отдельные gRPC- и REST-обработчики.

**Последствия.** Один контракт и одна валидация; нужны buf и генерация кода; JSON-представление `oneof` проверяется тестами.

## ADR-2. RabbitMQ 4.1

**Контекст.** Нужны routing по каналам, задержки retry и DLQ без отдельного планировщика.

**Решение.** RabbitMQ 4.1, quorum queues, persistent messages, publisher confirms, manual ack. Kafka и NATS не используются.

**Альтернативы.** Kafka - log без удобных per-message TTL и DLQ; NATS - меньше подходит для quorum и управления очередями.

**Последствия.** Очереди и аргументы объявляются кодом; смена аргументов требует нового имени очереди; топология тестируется интеграционно. Переподключением владеет `broker.Manager`: он заново объявляет топологию на каждом соединении, запускает handler для этого соединения и переходит на backoff 1s→30s с джиттером.

## ADR-3. Transactional outbox

**Контекст.** Запись в PostgreSQL и RabbitMQ не атомарна: расхождение возможно на create, retry и DLQ.

**Решение.** API пишет `notifications`, `idempotency_keys` и `outbox(delivery)` одной транзакцией; relay читает outbox и публикует delivery-события с confirm. Worker сохраняет attempt и статус одной транзакцией, затем публикует retry или DLQ напрямую в брокер и ждёт publisher confirm. Для retry и DLQ ack исходного сообщения - только после commit и успешной публикации.

**Альтернативы.** Dual-write; компенсационная джоба; CDC/Debezium.

**Последствия.** `outbox.id` - ключ события; `outbox.message_id` - delivery ID, повторяется в retry/DLQ и не имеет unique. Нужны claim/lease, backoff, janitor и дедупликация на worker. Падение после сохранения результата до публикации retry/DLQ оставляет сообщение unacked; после перезапуска оно обрабатывается повторно с тем же delivery ID. Publisher и consumer создаются на каждое соединение; при его потере старые publisher и channel закрываются, а Manager перезапускает relay или handler на новом соединении.

## ADR-4. TTL retry вместо плагина и nack

**Контекст.** Retry не должен крутиться горячим циклом и не должен требовать отдельного брокера или плагина.

**Решение.** Quorum-очереди с `x-message-ttl` и DLX обратно в delivery. Задержки 5s / 30s / 2m / 10m. Worker сохраняет attempt и статус, затем публикует retry напрямую в `notify.retry` с routing key `retry.<channel>.<delay>`; ack - после publisher confirm. `nack(requeue=true)` для retry не используется.

**Альтернативы.** `rabbitmq_delayed_message_exchange`; `nack(requeue=true)`; планировщик в PostgreSQL.

**Последствия.** Одна очередь на канал и задержку; набор задержек должен совпадать у всех сервисов; падение после commit до публикации retry приводит к повторной обработке с тем же delivery ID; TTL и DLQ проверяются интеграционно. Прямые публикации retry и DLQ идут через publisher текущего соединения; после reconnect Manager заново объявляет retry-топологию, поэтому ручное восстановление не требуется.

## ADR-5. At-least-once и delivery ID

**Контекст.** Внешний SMTP или HTTP не даёт exactly-once: если провайдер принял отправку, а процесс упал до commit результата, повторная доставка неизбежна. Это окно неустранимо на стороне отправителя.

**Решение.** Гарантия at-least-once, не exactly-once. `message_id` из outbox - delivery ID; он стабилен через retry и DLQ, включая повторную отправку после crash-window. Email `Message-ID` строится из delivery ID как `<delivery-id@notifyhub.local>`, а notification ID передаётся провайдеру отдельно для логов; webhook передаёт тот же delivery ID в `X-NotifyHub-Delivery`. Replay создаёт новый delivery ID осознанно: это новая доставка, а не продолжение старой. Получатель дедуплицирует по delivery ID.

**Альтернативы.** Обещать exactly-once; хранить подтверждение провайдера - не решает окно полностью.

**Последствия.** Crash-window документируется и тестируется; для email дедупликация зависит от получателя; для webhook обязательна дедупликация по заголовку. Демо-приёмник дедуплицирует по `X-NotifyHub-Delivery` и хранит статус первой обработки in-memory.

## ADR-6. Idempotency в PostgreSQL

**Контекст.** Нужен TTL 24 часа и защита create от повторов; Redis в v1 не нужен.

**Решение.** Уникальный `idempotency_keys.key` и хеш сырого запроса. Тот же ключ и тело → существующее уведомление; другой хеш → `409`. TTL 24 часа, janitor удаляет истёкшие строки.

**Альтернативы.** Redis SETNX; idempotency key провайдера.

**Последствия.** PostgreSQL остаётся единственной истиной; хеш считается до дефолтов; конкурентные вставки разрешаются unique-констрейнтом.

## ADR-7. SSRF-защита webhook

**Контекст.** URL webhook задаёт клиент, поэтому запрос может уйти в private network, loopback или metadata-сервис.

**Решение.** Запрещены private, loopback, link-local, multicast и IPv4-mapped адреса. Safe dialer резолвит хост и соединяется только с разрешённым IP, proxy отключён, каждый redirect проверяется. `WEBHOOK_ALLOW_PRIVATE=true` разрешён только при `APP_ENV=dev`, иначе старт падает.

**Альтернативы.** Проверять только URL - DNS rebinding обходит; egress proxy - вне v1.

**Последствия.** Ошибка SSRF - permanent, без retry; dev-демо требует явного флага; тесты используют fake resolver.

## ADR-8. Шифрование webhook-секрета

**Контекст.** Секрет нужен для HMAC, но не должен лежать в БД открытым текстом и не должен возвращаться повторно.

**Решение.** 32 случайных байта, AES-256-GCM, nonce и ciphertext хранятся раздельно, AAD - ID endpoint’а. Ключ `WEBHOOK_SECRET_KEY` - base64 от 32 байт. Секрет возвращается только в ответе на create.

**Альтернативы.** Plaintext; хранить только хеш - нельзя подписывать; KMS - вне v1.

**Последствия.** Потеря ключа делает старые секреты нечитаемыми; ротация ключа не входит в v1; List и Get никогда не возвращают секрет.

## ADR-9. Generated code в git

**Контекст.** Сборка не должна требовать `buf` и protoc-плагинов у каждого разработчика и в CI до генерации.

**Решение.** Каталог `gen/` коммитится. CI проверяет, что `buf generate` не меняет файлы; версии плагинов фиксируются в `buf.gen.yaml`.

**Альтернативы.** Генерировать в `go generate` на каждой машине; хранить только артефакты сборки.

**Последствия.** Изменение proto даёт diff в PR; нужно обновлять `gen/` тем же коммитом; `buf lint` и `buf breaking` остаются обязательными.

## ADR-10. Полный compose-стек и one-shot migrate

**Контекст.** Локальный стенд должен подниматься одной командой, а миграции не должны выполняться в entrypoint приложений: иначе каждый рестарт `api`, `outbox` или `worker` затрагивает схему.

**Решение.** Compose включает инфраструктуру, one-shot `migrate` и сервисы `api`, `outbox`, `worker`. `make up` собирает образы и ждёт healthy; `migrate` применяет схему до старта приложений и при повторном запуске идемпотентен. Runtime-образы - distroless static nonroot без shell. Внутри сети compose переопределяет URL на имена сервисов, а `.env` хранит локальные host-адреса для запуска без compose.

**Альтернативы.** Миграции в entrypoint приложений; compose только с инфраструктурой; запуск всех процессов локальными бинарниками.

**Последствия.** Приложения зависят от успешного завершения `migrate`; повторный `make up` не применяет схему заново и пишет `no migrations to run`; перезапуск приложений из-за миграции не нужен. `make down` сохраняет volumes, `make down-v` удаляет данные. Локальный запуск через `go run ./cmd/...` остаётся поддерживаемым.

## ADR-11. OpenTelemetry tracing

**Контекст.** Нужен один trace от HTTP-запроса до провайдера через асинхронные outbox и RabbitMQ, без привязки к вендорскому агенту и без PII в телеметрии.

**Решение.** `api`, `outbox` и `worker` инициализируют OTel SDK в `internal/observability/tracing.go`. Resource содержит `service.name` (`notifyhub-api`, `notifyhub-outbox`, `notifyhub-worker`), `service.version` и `deployment.environment`. Экспорт - OTLP gRPC в Jaeger (`OTEL_EXPORTER_OTLP_ENDPOINT`), в compose `jaeger:4317`, локально `localhost:4317`; пустой endpoint отключает экспортёр, но оставляет W3C-пропагатор и sampling. `traceparent` сохраняется в `outbox.trace_parent` как исходный parent, relay создаёт `outbox.publish` и инжектирует его контекст в AMQP header `traceparent` через AMQP carrier, worker извлекает header и создаёт `worker.deliver`. Retry и DLQ переносят контекст текущего worker-спана с fallback на исходный. Спаны провайдеров - `provider.email` и `provider.webhook` с безопасными атрибутами и очищенными ошибками. Сэмплирование - `ParentBased(TraceIDRatioBased)`, `OTEL_SAMPLE_RATIO` от `0` до `1`, по умолчанию `1.0` в dev и `0.1` иначе. Экспортёр работает асинхронно, shutdown ограничен 5 секундами.

**Альтернативы.** Только логи и метрики без trace; вендорский SDK или агент; не сохранять `traceparent` в outbox и начинать новый trace в worker.

**Последствия.** Один trace связывает синхронный API, outbox, RabbitMQ и worker; propagation не меняет тело сообщения и семантику доставки, at-least-once сохраняется. Дубли и retry могут давать несколько worker-спанов в одном trace, replay начинает новый trace. Недоступность Jaeger не влияет на доставку: спаны теряются, приложение продолжает работу. Сэмплирование оставляет часть запросов без trace, метрики и логи при этом сохраняются. Прикладные атрибуты ограничены безопасными метаданными; email, payload, тело, секреты и подписи не добавляются. Стандартный HTTP-спан otelhttp может содержать `url.path`, `user_agent.original` и сетевые адреса.

## ADR-12. Prometheus-метрики с приватным реестром

**Контекст.** Нужны метрики приложений и RabbitMQ на локальном стенде без вендорского агента, с ограниченной кардинальностью и без PII. Глобальный реестр не подходит: несколько экземпляров и тесты в одном процессе конфликтуют за регистрацию, а состав метрик должен быть одинаковым у `api`, `outbox` и `worker`.

**Решение.** `internal/observability/metrics.go` содержит одну структуру `Metrics` и один приватный `prometheus.Registry` на процесс. Коллекторы создаются конструктором; `promauto` и `prometheus.DefaultRegisterer` не используются. В реестр входят Go- и process-коллекторы, `metrics.Handler()` отдаёт его через `promhttp.HandlerFor`. `api`, `outbox` и `worker` поднимают `/metrics` и `/healthz` на `METRICS_ADDR`: внутри compose это `:9091`, `:9092` и `:9093`, наружу опубликованы `9191`, `9192` и `9193`. Публичный API на `:8081` метрики не отдаёт. Compose запускает `prom/prometheus:v3.5.0` на `:9090` с конфигом `deploy/prometheus/prometheus.yml`; scrape interval 5s, evaluation interval 10s, retention 7d. Jobs `prometheus`, `notifyhub-api`, `notifyhub-outbox`, `notifyhub-worker` и `rabbitmq` скрейпят приложения и RabbitMQ plugin на `rabbitmq:15692`, история хранится в volume `prom_data`. В RabbitMQ включены per-object metrics, поэтому queue-метрики содержат label `queue`. Имена метрик приложений имеют префикс `notifyhub_`, метки ограничены `method`, `code`, `channel`, `status`, `result`, `outcome` и `class`. Notification/message ID, email, payload, текст ошибки и URL в метки не попадают. Гистограммы используют границы от `5ms` до `30s`.

**Альтернативы.** `promauto` и глобальный реестр; OTel metrics SDK с OTLP-экспортом; отдельный набор метрик в каждом сервисе; только логи и RabbitMQ Management API.

**Последствия.** Тесты и несколько экземпляров не конфликтуют за глобальный реестр, а состав метрик одинаков у `api`, `outbox` и `worker`. Поэтому скалярные gauge видны во всех процессах: для outbox gauge используется `job="notifyhub-outbox"`, для in-flight - `job="notifyhub-worker"`, а серии `CounterVec` появляются только после первого события. Статистику outbox обновляет отдельный reporter раз в 5 секунд независимо от relay и соединения с RabbitMQ, `notifyhub_worker_in_flight` показывает одновременно обрабатываемые доставки. `cmd/replay` создаёт `notifyhub_replay_total`, но это one-shot CLI без HTTP-сервера, поэтому Prometheus его не скрейпит. Prometheus не влияет на доставку: его недоступность не останавливает процессы, а потеря `prom_data` затрагивает только историю метрик. `/metrics` и Prometheus не имеют аутентификации и рассчитаны на локальный стенд.

## ADR-13. Grafana dashboard и alert rules как код

**Контекст.** Нужен один экран состояния доставки и автоматическое обнаружение деградации до того, как её заметит пользователь. Настройка Grafana кликами не воспроизводится, а dashboard ломается, если datasource UID меняется или запрос не переносит нулевой трафик.

**Решение.** Compose запускает `grafana/grafana:11.5.0` на `:3000` с provisioning из `deploy/grafana/provisioning`: datasource `Prometheus` с фиксированным UID `prometheus` и файловый provider dashboard'ов. Dashboard `NotifyHub Overview` хранится в `deploy/grafana/dashboards/notifyhub.json` и содержит RPS создания и доставки, error rate, latency p50/p95/p99, retry/DLQ, глубину очередей, consumers, outbox lag/pending и in-flight. Переменные `channel` и `interval` заданы в JSON; панели используют `or vector(0)` и не падают при нуле трафика. Alert rules лежат в `deploy/prometheus/alerts.yml`: DLQ, outbox lag, delivery error rate, queue backlog, no consumers и reconnect storm. Правила валидируются `promtool check rules`; Grafana и Alertmanager не управляют доставкой.

**Альтернативы.** Ручная настройка Grafana; dashboard в базе Grafana без JSON в git; алерты в Grafana вместо Prometheus; отдельный Alertmanager и внешние уведомления.

**Последствия.** Стенд воспроизводится одной командой `make up`, dashboard и алерты проходят review в git. Datasource UID фиксирован, поэтому JSON не зависит от порядка создания datasource. Alert rules используют `clamp_min` для отношения ошибок и `max`/`sum` для gauge очередей, поэтому не делят на ноль и не применяют `rate` к gauge. Состояние алертов видно в Prometheus UI `/alerts`; внешней маршрутизации уведомлений и Alertmanager в рамках этапа нет. Grafana хранит состояние в volume `grafana_data`, а `make down-v` удаляет его вместе с `prom_data`.
