# NotifyHub - DECISIONS

Восемь решений, которые определяют v1. Формат: контекст, решение,
альтернативы, последствия.

## ADR-1. gRPC + grpc-gateway

**Контекст.** Нужен один контракт для Go-клиентов, curl и будущих интеграций.

**Решение.** Proto-first: gRPC на `:50051` - источник истины, REST на `:8081`
генерируется через grpc-gateway v2. Отдельного ручного REST-слоя нет.

**Альтернативы.** REST-only; два независимых контракта; GraphQL.

**Последствия.** Один контракт и одна валидация; нужны `buf` и кодогенерация.
JSON-представление `oneof` и ошибки gateway проверяются тестами.

## ADR-2. RabbitMQ 4.1

**Контекст.** Нужны routing по каналам, задержки retry, DLQ и независимые
consumer'ы без отдельного планировщика.

**Решение.** RabbitMQ 4.1 с quorum queues, persistent messages, publisher
confirms и manual ack. Обменники `notify.delivery`, `notify.retry`, `notify.dlx`;
retry-очереди с `x-message-ttl` возвращают сообщения в delivery.

**Альтернативы.** PostgreSQL polling без брокера; Kafka; Redis streams;
встроенный scheduler в приложении.

**Последствия.** Retry и DLQ описаны декларативно, но топология должна
объявляться идемпотентно. При смене аргументов очереди нужно новое имя.
RabbitMQ Management UI и prometheus plugin входят в локальный стенд.

## ADR-3. Transactional outbox

**Контекст.** Нельзя терять уведомление между commit в PostgreSQL и publish
в RabbitMQ.

**Решение.** Уведомление, idempotency key и outbox-событие создаются в одной
транзакции. Relay забирает события через claim, публикует с confirm и только
потом помечает `published_at`. При ошибке событие получает backoff и
`last_error`. Janitor снимает зависшие claim.

**Альтернативы.** Публикация до commit; dual write; CDC; внешний scheduler.

**Последствия.** Медленный relay не теряет данные, но накапливает lag.
Outbox требует janitor и отдельного процесса; published-события ретенятся
`RETENTION_OUTBOX` и затем удаляются.

## ADR-4. TTL retry вместо плагина и nack

**Контекст.** Нужны предсказуемые задержки 5s, 30s, 2m, 10m и ограниченное
число попыток без блокировки worker.

**Решение.** Retry-очереди с TTL и dead-letter routing в delivery. После
исчерпания плана worker отправляет сообщение в DLQ. Горячего requeue с
задержкой в process нет.

**Альтернативы.** `x-delayed-message` plugin; `Nack(requeue=true)`; внешний
scheduler; повтор в памяти.

**Последствия.** Задержка задаётся топологией; изменение `RETRY_DELAYS`
добавляет новые очереди. Сообщение живёт в retry-очереди, пока TTL не
истечёт; worker не занят ожиданием.

## ADR-5. At-least-once и delivery ID

**Контекст.** Гарантировать exactly-once между PostgreSQL, RabbitMQ и
внешним provider невозможно без транзакции с провайдером.

**Решение.** Гарантируем at-least-once. `outbox.message_id` - стабильный
delivery ID: он не меняется через retry/DLQ, передаётся в email `Message-ID`
и webhook `X-NotifyHub-Delivery`. Replay создаёт новый ID.

**Альтернативы.** At-most-once; exactly-once через idempotency на стороне
провайдера; отказ от retry.

**Последствия.** Получатель должен дедуплицировать по delivery ID. После
crash-window возможен повтор; история attempts и replay audit помогают
разбираться. Семантика описана в README, SPEC и WEBHOOK.

## ADR-6. Idempotency в PostgreSQL

**Контекст.** Клиент может повторить create из-за timeout, не зная, был ли
запрос принят.

**Решение.** `idempotency_keys` с уникальным ключом и SHA-256 канонического
запроса. Повтор с тем же телом возвращает существующий notification; другое
тело даёт `409`. Ключ создаётся в одной транзакции с notification и outbox.

**Альтернативы.** Хранить ключи в Redis; не поддерживать idempotency; TTL
на уровне gateway; сравнение сырого JSON.

**Последствия.** Канонический JSON сортирует ключи и нормализует timestamp,
поэтому порядок полей не влияет на hash. TTL ключей очищается janitor.
Повтор не создаёт новый outbox.

## ADR-7. SSRF-защита webhook

**Контекст.** URL webhook задаёт пользователь, и запрос уходит из внутренней
сети. Без проверки можно обратиться к metadata, localhost или БД.

**Решение.** Блокировать private/loopback/link-local/metadata диапазоны,
IPv4-mapped IPv6, userinfo и нестандартные схемы. На каждом dial резолвить
host заново и фильтровать все IP; cross-host redirect запрещён. Для dev
стенда `WEBHOOK_ALLOW_PRIVATE=true` разрешает receiver.

**Альтернативы.** Проверять только URL без dial; DNS-кеш; allowlist вручную;
отдельный egress-proxy.

**Последствия.** DNS rebinding не проходит, но DNS-ответы могут меняться
между проверкой и dial; поэтому проверка на dial обязательна. Ошибка
классифицируется как permanent, чтобы не тратить retry.

## ADR-8. Шифрование webhook-секрета

**Контекст.** Секрет HMAC нужен worker'у для каждой доставки, но не должен
лежать в БД открытым или попадать в логи.

**Решение.** AES-256-GCM из `internal/secretbox`; ключ `WEBHOOK_SECRET_KEY`
(32 байта), nonce случайный, AAD = endpoint ID. API возвращает секрет только
при создании; worker расшифровывает его перед отправкой.

**Альтернативы.** Хранить секрет в plaintext; KMS/Vault; подписывать в API;
хранить только hash.

**Последствия.** Смена ключа требует перешифрования секретов. Потеря ключа
делает endpoints неотправляемыми. Секрет, подпись, timestamp и тело не
логируются; provider error редактируется.
