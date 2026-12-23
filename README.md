# Async Payment Processor

Асинхронный сервис процессинга платежей. API принимает запрос, сохраняет платеж и событие Outbox в одной транзакции PostgreSQL, consumer эмулирует платежный шлюз и отправляет webhook о результате.

## Возможности

- `POST /api/v1/payments` и `GET /api/v1/payments/{payment_id}`
- Аутентификация заголовком `X-API-Key`
- Идемпотентность создания через `Idempotency-Key`
- Transactional Outbox и очередь `payments.new`
- Один логический consumer: процессинг, webhook, retry, recovery
- Повторные попытки с экспоненциальной задержкой и Dead Letter Queue
- Защита webhook URL от SSRF и DNS rebinding

Служебные `GET /health/live` и `GET /health/ready` не входят в бизнес-контракт задания и доступны без API-ключа. Readiness API проверяет только PostgreSQL.

## Архитектура

```mermaid
flowchart LR
    Client --> API[FastAPI]
    API --> DB[(PostgreSQL)]
    DB --> Publisher[Outbox Publisher]
    Publisher --> MQ[RabbitMQ]
    MQ --> Consumer[Payment Consumer]
    Consumer --> Gateway[Gateway Emulator]
    Consumer --> DB
    Consumer --> Webhook[Webhook Receiver]
    Recovery[Recovery Loop] --> DB
    Publisher --> DLQ[payments.dlq]
```

Compose поднимает `postgres`, `rabbitmq`, одноразовый `migrate`, `api` и `consumer`. Outbox Publisher и Recovery Loop работают внутри процесса consumer. Приложение использует две таблицы: `payments` и `outbox`.

## Быстрый старт

Нужны Docker, Docker Compose и свободные порты `5432`, `5672`, `15672`, `8000`.

```bash
cp .env.example .env
docker compose up --build
```

Локальные значения в `.env.example` предназначены только для разработки. API-ключ по умолчанию: `local-dev-only-api-key`.

Проверка готовности:

```bash
curl -sS http://127.0.0.1:8000/health/live
curl -sS http://127.0.0.1:8000/health/ready
```

Остановка с сохранением томов:

```bash
docker compose down
```

Полная очистка локальных данных Compose:

```bash
docker compose down -v
```

## Конфигурация

Основные переменные окружения:

| Переменная | Назначение |
|---|---|
| `APP_ENV` | `local`, `test` или `production` |
| `API_KEY` | Статический ключ `X-API-Key` |
| `DATABASE_URL` | PostgreSQL DSN |
| `RABBITMQ_URL` | AMQP URL |
| `GATEWAY_SEED` | Seed детерминированного результата шлюза |
| `GATEWAY_MIN_DELAY` / `GATEWAY_MAX_DELAY` | Задержка эмуляции, по умолчанию 2-5 с |
| `GATEWAY_SUCCESS_RATE` | Доля успеха, по умолчанию `0.9` |
| `RETRY_BASE_DELAY` | Базовая задержка retry, по умолчанию 2 с |
| `WEBHOOK_ALLOW_HTTP` | Разрешить HTTP webhook, по умолчанию `false` |
| `WEBHOOK_ALLOWED_HOSTS` | Allowlist хостов только в профиле `test` |

Полный список локальных значений: [`.env.example`](.env.example).

По умолчанию webhook принимает только HTTPS. `WEBHOOK_ALLOW_HTTP=true` отдельно разрешает HTTP. Loopback, private, link-local и другие запрещенные адреса отклоняются; исключение для конкретного хоста требует `APP_ENV=test` и явного `WEBHOOK_ALLOWED_HOSTS`.

## API

Все бизнес-запросы требуют `X-API-Key`. Создание платежа дополнительно требует `Idempotency-Key`.

### Создание платежа

```bash
curl -sS -X POST http://127.0.0.1:8000/api/v1/payments \
  -H "Content-Type: application/json" \
  -H "X-API-Key: local-dev-only-api-key" \
  -H "Idempotency-Key: order-1001" \
  -d '{
    "amount": "1500.00",
    "currency": "RUB",
    "description": "Order payment",
    "metadata": {"order_id": "ORD-1001"},
    "webhook_url": "https://example.com/webhooks/payments"
  }'
```

`https://example.com/webhooks/payments` подходит для проверки контракта создания. Для статуса webhook `delivered` нужен реальный HTTPS-получатель, который отвечает `2xx`.

Успешный ответ: `202 Accepted`.

```json
{
  "payment_id": "b9c84e12-7b6f-4d58-a893-ec718cc1207a",
  "status": "pending",
  "created_at": "2026-01-01T12:00:00Z"
}
```

Повтор идентичного запроса с тем же ключом возвращает тот же `payment_id` и актуальный статус. Тот же ключ с другим содержимым дает `409 Conflict`.

`amount` принимается как JSON-строка или JSON-число и разбирается в `Decimal` без промежуточного `float`. Допустимы `RUB`, `USD`, `EUR`. Неизвестные поля отклоняются.

### Получение платежа

```bash
curl -sS http://127.0.0.1:8000/api/v1/payments/b9c84e12-7b6f-4d58-a893-ec718cc1207a \
  -H "X-API-Key: local-dev-only-api-key"
```

```json
{
  "payment_id": "b9c84e12-7b6f-4d58-a893-ec718cc1207a",
  "amount": "1500.00",
  "currency": "RUB",
  "description": "Order payment",
  "metadata": {"order_id": "ORD-1001"},
  "status": "succeeded",
  "webhook_url": "https://example.com/webhooks/payments",
  "webhook_status": "delivered",
  "created_at": "2026-01-01T12:00:00Z",
  "processed_at": "2026-01-01T12:00:03Z"
}
```

Бизнес-статусы: `pending`, `succeeded`, `failed`. Статусы webhook: `not_ready`, `pending`, `delivered`, `exhausted`. Ошибка webhook не меняет бизнес-статус платежа.

Ошибки возвращаются как RFC 9457 Problem Details с `Content-Type: application/problem+json`.

| Код | Условие |
|---|---|
| 400 | Нет или некорректен `Idempotency-Key` |
| 401 | Нет или неверен `X-API-Key` |
| 404 | Платеж не найден |
| 409 | Конфликт `Idempotency-Key` |
| 413 | Тело больше 64 KiB |
| 415 | Content-Type не `application/json` |
| 422 | Ошибка валидации |
| 503 | PostgreSQL недоступна |

Создание платежа не зависит от доступности RabbitMQ: событие остается в Outbox до публикации.

## Webhook

После терминального статуса сервис отправляет `POST` на `webhook_url`.

Заголовки:

```http
X-Event-ID: <stable-webhook-event-id>
X-Correlation-ID: <correlation-id>
Content-Type: application/json
```

Тело:

```json
{
  "event_id": "b15e6822-1645-4e51-98e4-931b90e9a80a",
  "event_type": "payment.completed",
  "event_version": 1,
  "payment_id": "b9c84e12-7b6f-4d58-a893-ec718cc1207a",
  "status": "succeeded",
  "amount": "1500.00",
  "currency": "RUB",
  "metadata": {"order_id": "ORD-1001"},
  "processed_at": "2026-01-01T12:00:03Z"
}
```

Любой HTTP `2xx` считается успехом. Повторные отправки сохраняют тот же `event_id` и payload. Получатель должен уметь дедуплицировать уведомления по `event_id`. Подпись webhook в этой версии не реализована.

## Схема данных

`payments` хранит бизнес-поля платежа и техническое состояние исполнения: fingerprint, lease, fencing token, generation, счетчики попыток, retry deadline, `processing_exhausted_at` и состояние webhook.

`outbox` хранит события публикации: тип, payload, `available_at`, claim и `published_at`. Уникальный `deduplication_key` не дает создать повторное retry- или recovery-событие той же операции.

Отдельных таблиц inbox, jobs или webhook deliveries нет.

## Идемпотентность

API использует `UNIQUE(idempotency_key)` и атомарный insert. Fingerprint - SHA-256 канонического payload. Эквивалентные суммы и порядок ключей metadata дают один fingerprint.

Consumer не меняет терминальный статус при повторной доставке. Lease и fencing не позволяют двум обработчикам одновременно завершить одну операцию и не дают просроченному владельцу записать результат.

Шлюз и webhook остаются at-least-once: внешний вызов может повториться после истечения lease или потери HTTP-ответа.

## Outbox

Платеж и начальное событие `payment.created` фиксируются одной транзакцией. Publisher выбирает готовые строки через `FOR UPDATE SKIP LOCKED`, публикует persistent-сообщение с publisher confirm и `mandatory` routing и отмечает событие опубликованным только после подтверждения и успешной маршрутизации.

Падение между confirm брокера и записью `published_at` приводит к безопасной повторной публикации. Недоступность RabbitMQ не откатывает уже созданный платеж.

## Retry и DLQ

Для процессинга и webhook действуют независимые бюджеты: максимум три начатые попытки. Перед второй и третьей попыткой выдерживаются 2 и 4 секунды при `RETRY_BASE_DELAY=2`.

Retry deadline хранится в PostgreSQL. Дубликат сообщения до срока не обходит backoff и не расходует попытку. Прикладной retry планируется через Outbox, не занимая обработчик на время задержки.

Временные ошибки: timeout шлюза, сетевые ошибки webhook, HTTP 408, 429 и 5xx. Постоянные ошибки webhook: прочие 4xx, 3xx и запрещенный destination. Штатный отказ шлюза переводит платеж в `failed` и не отправляет сообщение в DLQ.

После исчерпания технических попыток или постоянной ошибки сервис фиксирует состояние и публикует диагностическое событие в `payments.dlq`. Если процессинг исчерпан, платеж остается `pending` с заполненным `processing_exhausted_at`. DLQ автоматически не переобрабатывается. Ручного DLQ API нет.

`x-delivery-limit=20` у quorum-очереди - страховка брокера, а не бюджет трех прикладных попыток.

## Гарантии доставки

Модель: at-least-once при сохранности одного узла PostgreSQL и RabbitMQ плюс идемпотентная обработка.

- Подтвержденное API создание платежа сохраняется в PostgreSQL вместе с Outbox-событием
- Сообщение подтверждается только после durable completion или durable continuation
- Exactly-once внешних вызовов и webhook не гарантируется
- Потеря диска или единственного узла RabbitMQ вне заявленных гарантий

## Тесты

Нужны Python 3.12, [uv](https://docs.astral.sh/uv/) и Docker: integration, e2e и resilience поднимают реальные PostgreSQL 16 и RabbitMQ 4.1 через testcontainers, если не заданы `INTEGRATION_DATABASE_URL` и `INTEGRATION_RABBITMQ_URL`. Для полного E2E-прогона не задавайте `INTEGRATION_RABBITMQ_URL`: сценарий приостановки брокера требует выделенного тестового контейнера.

```bash
uv sync --locked
uv run ruff check .
uv run ruff format --check .
uv run mypy src
uv run pytest -m unit
uv run pytest -m integration
uv run pytest -m e2e
uv run pytest -m resilience
uv run pytest
```

На Windows команды тестов и линтеров выполняйте в WSL Ubuntu, где доступен Docker.

## Ограничения

- Нет реального платежного шлюза и финансового ledger
- Нет exactly-once доставки webhook и вызова шлюза
- Нет multi-node HA RabbitMQ
- Нет политики хранения и очистки Outbox
- Нет API управления DLQ
- Нет подписи webhook
- Нет мультитенантности, ротации API-ключа и распределенного rate limiting
- Health endpoints API доступны без `X-API-Key`
- Локальные ключи и пароли из `.env.example` нельзя использовать в production
