# Email-провайдер

## Отправка

`internal/provider/email` реализует `Sender.Send(ctx, EmailMessage) (Result, error)`. Отправка идёт через `github.com/wneessen/go-mail`, тело письма - только `text/plain`.

| `SMTP_TLS` | Поведение |
|---|---|
| `none` | Без TLS, только для локальной разработки и MailHog |
| `starttls` | Обязательный STARTTLS |
| `tls` | Неявный TLS с первого байта |

При `APP_ENV=prod` режим `none` запрещён конфигурацией. Таймаут отправки берётся из `DELIVERY_TIMEOUT` и дополнительно ограничивает контекст отправки.

## Message-ID

Для delivery ID `6ba7b810-9dad-11d1-80b4-00c04fd430c8`:

```text
<6ba7b810-9dad-11d1-80b4-00c04fd430c8@notifyhub.local>
```

Message-ID строится из delivery ID, а не из notification ID. Delivery ID не зависит от попытки, поэтому retry остаётся тем же письмом для получателя и дедупликации. Notification ID передаётся провайдеру отдельно и используется только в логах.

## Шаблоны

Тема и тело рендерятся `text/template` с `missingkey=error`. В данные входят ключи payload на верхнем уровне, а также `payload`, `notification_id` и `email`. Отсутствующий ключ, синтаксическая ошибка или ошибка исполнения останавливают отправку.

Заголовок Subject очищается от CR/LF и ограничивается 200 символами Unicode. Адрес получателя проверяется через `net/mail.ParseAddress`, тело ограничено 1 МиБ. HTML не поддерживается.

## Классификация ошибок

| Ошибка | Класс |
|---|---|
| `SMTP 4xx` (`textproto.Error` или `go-mail.SendError.ErrorCode`) | transient |
| `SMTP 5xx` | permanent |
| DNS, connection refused, network timeout, `context.DeadlineExceeded` | transient |
| Невалидный адрес, пустой Message-ID, тело больше лимита | permanent |
| Ошибка шаблона: parse, execute, missing key | permanent для worker |
| Неизвестная ошибка | transient |

`email.Classify`, `email.IsTransient`, `email.IsPermanent` и `email.ErrorCode` фиксируют это поведение для retry-политики worker.

Успешная отправка возвращает `ProviderStatus=250`. При SMTP-ошибке `ProviderStatus` равен коду ответа, иначе `0`.

## Логи

Логируются `notification_id`, `message_id`, `provider_status`, `duration_ms` и текст ошибки. Тело письма, тема, заголовки и полный адрес получателя в логи не попадают; при ошибке известные значения заменяются на `[REDACTED]`.

## Трассировка

Вызов провайдера создаёт client-спан `provider.email`, дочерний к `worker.deliver`. В атрибуты спана входят только безопасные метаданные: `server.address`, `server.port`, `notification.id`, `delivery.message_id` и `smtp.status_code`. Спан не содержит адрес получателя, тему, тело, заголовки письма и payload. При ошибке спан получает статус Error, а сообщение содержит только класс и SMTP-код; PII и текст письма в телеметрию не включаются.

## Проверка

Unit-тесты используют локальный fake SMTP для 250/451/550. Интеграционный тест отправляет письмо в MailHog и проверяет его через `/api/v2/messages`:

```sh
set -a; . ./.env; set +a
go test -count=1 -tags=integration ./internal/provider/email -run TestMailHog -v
```
