# NotifyHub — DECISIONS

Восемь решений, которые определяют v1. Формат: контекст, решение, альтернативы, последствия.

## ADR-1. gRPC + grpc-gateway

**Контекст.** Нужен один контракт для Go-клиентов, curl и будущих интеграций.

**Решение.** Proto-first: gRPC на `:50051` — источник истины, REST на `:8080` генерируется через grpc-gateway v2. Ручного REST-слоя нет.

**Альтернативы.** REST-only; отдельные gRPC- и REST-обработчики.

**Последствия.** Один контракт и одна валидация; нужны buf и генерация кода; JSON-представление `oneof` проверяется тестами.

## ADR-2. RabbitMQ 4.1

**Контекст.** Нужны routing по каналам, задержки retry и DLQ без отдельного планировщика.

**Решение.** RabbitMQ 4.1, quorum queues, persistent messages, publisher confirms, manual ack. Kafka и NATS не используются.

**Альтернативы.** Kafka — log без удобных per-message TTL и DLQ; NATS — меньше подходит для quorum и управления очередями.

**Последствия.** Очереди и аргументы объявляются кодом; смена аргументов требует нового имени очереди; топология тестируется интеграционно.

## ADR-3. Transactional outbox

**Контекст.** API и worker не должны писать в PostgreSQL и RabbitMQ по отдельности: расхождение возможно не только на create, но и на retry/DLQ.

**Решение.** Outbox — единственный путь в брокер. API пишет `notifications`, `idempotency_keys` и `outbox(delivery)` одной транзакцией. Worker пишет attempt, статус и `outbox(retry|dlq)` одной транзакцией. Relay читает все события и публикует с confirm; ни API, ни worker не публикуют напрямую.

**Альтернативы.** Dual-write; компенсационная джоба; CDC/Debezium.

**Последствия.** `outbox.id` — ключ события; `outbox.message_id` — delivery ID, повторяется в retry/DLQ и не имеет unique. Ack — после commit. Нужны claim/lease, backoff, janitor и дедупликация на worker.

## ADR-4. TTL retry вместо плагина и nack

**Контекст.** Retry не должен крутиться горячим циклом и не должен требовать отдельного брокера или плагина.

**Решение.** Quorum-очереди с `x-message-ttl` и DLX обратно в delivery. Задержки 5s / 30s / 2m / 10m. Worker пишет `outbox(retry)` в транзакции, relay публикует событие в нужную TTL-очередь. `nack(requeue=true)` для retry не используется.

**Альтернативы.** `rabbitmq_delayed_message_exchange`; `nack(requeue=true)`; планировщик в PostgreSQL.

**Последствия.** Одна очередь на канал и задержку; набор задержек должен совпадать у всех сервисов; retry-событие переживает падение worker; TTL и DLQ проверяются интеграционно.

## ADR-5. At-least-once и delivery ID

**Контекст.** Внешний SMTP или HTTP не даёт exactly-once: падение после отправки до commit неизбежно оставляет окно дубля.

**Решение.** Гарантия at-least-once. `message_id` из outbox — delivery ID; он стабилен через retry и повторяется в outbox-событиях `retry`/`dlq`. Email `Message-ID` и `X-NotifyHub-Delivery` используют его. Replay создаёт новый ID осознанно. Получатель дедуплицирует по delivery ID.

**Альтернативы.** Обещать exactly-once; хранить подтверждение провайдера — не решает окно полностью.

**Последствия.** Crash-window документируется и тестируется; для email дедупликация зависит от получателя; для webhook обязательна дедупликация по заголовку.

## ADR-6. Idempotency в PostgreSQL

**Контекст.** Нужен TTL 24 часа и защита create от повторов; Redis в v1 не нужен.

**Решение.** Уникальный `idempotency_keys.key` и хеш сырого запроса. Тот же ключ и тело → существующее уведомление; другой хеш → `409`. TTL 24 часа, janitor удаляет истёкшие строки.

**Альтернативы.** Redis SETNX; idempotency key провайдера.

**Последствия.** PostgreSQL остаётся единственной истиной; хеш считается до дефолтов; конкурентные вставки разрешаются unique-констрейнтом.

## ADR-7. SSRF-защита webhook

**Контекст.** URL webhook задаёт клиент, поэтому запрос может уйти в private network, loopback или metadata-сервис.

**Решение.** Запрещены private, loopback, link-local, multicast и IPv4-mapped адреса. Safe dialer резолвит хост и соединяется только с разрешённым IP, proxy отключён, каждый redirect проверяется. `WEBHOOK_ALLOW_PRIVATE=true` разрешён только при `APP_ENV=dev`, иначе старт падает.

**Альтернативы.** Проверять только URL — DNS rebinding обходит; egress proxy — вне v1.

**Последствия.** Ошибка SSRF — permanent, без retry; dev-демо требует явного флага; тесты используют fake resolver.

## ADR-8. Шифрование webhook-секрета

**Контекст.** Секрет нужен для HMAC, но не должен лежать в БД открытым текстом и не должен возвращаться повторно.

**Решение.** 32 случайных байта, AES-256-GCM, nonce и ciphertext хранятся раздельно, AAD — ID endpoint’а. Ключ `WEBHOOK_SECRET_KEY` — base64 от 32 байт. Секрет возвращается только в ответе на create.

**Альтернативы.** Plaintext; хранить только хеш — нельзя подписывать; KMS — вне v1.

**Последствия.** Потеря ключа делает старые секреты нечитаемыми; ротация ключа не входит в v1; List и Get никогда не возвращают секрет.
