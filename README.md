# Payments service

Асинхронный сервис процессинга платежей: принимает запрос на оплату, обрабатывает его через эмуляцию платёжного шлюза и уведомляет клиента webhook'ом.

**Стек:** FastAPI, Pydantic v2, SQLAlchemy 2.0 (async), PostgreSQL, RabbitMQ (FastStream), Alembic, Docker Compose.

## Запуск

```bash
cp .env.example .env          # API_KEY=change-me
docker compose up -d --build
```

Поднимаются `postgres`, `rabbitmq`, `api` (сам применяет миграции), `consumer` и `webhook-sink`: демо-получатель webhook'ов, который просто логирует их.

- API: http://localhost:8000, Swagger: http://localhost:8000/docs
- RabbitMQ: http://localhost:15672 (guest / guest)

## Примеры

```bash
# Создать платёж
curl -s -X POST localhost:8000/api/v1/payments \
  -H 'X-API-Key: change-me' -H 'Idempotency-Key: order-42' -H 'Content-Type: application/json' \
  -d '{"amount": "1500.00", "currency": "RUB", "description": "Order #42",
       "metadata": {"order_id": 42}, "webhook_url": "http://webhook-sink:9000/webhook"}'
# 202 {"payment_id": "…", "status": "pending", "created_at": "…"}

# Через 2–5 секунд
curl -s localhost:8000/api/v1/payments/<payment_id> -H 'X-API-Key: change-me'
# {"status": "succeeded", "processed_at": "…", "webhook_delivered_at": "…", …}

docker compose logs webhook-sink   # webhook <payment_id> status=succeeded
```

Повтор запроса с тем же `Idempotency-Key` и тем же телом вернёт тот же платёж (202). Тот же ключ с другим телом вернёт **409**. Без `X-API-Key` или с неверным ключом: **401**.

**Посмотреть DLQ в действии:** `FAIL_RATE=1 docker compose up -d webhook-sink`, создать платёж, через ~15 секунд сообщение окажется в очереди `payments.new.dlq` (видно в RabbitMQ UI).

## Архитектура

```
POST /payments ──► [ одна транзакция: payments + outbox ] ──► 202
                                   │
                    outbox relay (в процессе api, SELECT … FOR UPDATE SKIP LOCKED)
                                   ▼
            exchange payments ──► queue payments.new ──► consumer
                                        │ reject после 3 попыток
                                        ▼
            exchange payments.dlx ──► queue payments.new.dlq
```

### Outbox pattern
Платёж и событие `payment.created` пишутся в **одной транзакции**. Отдельный relay читает неопубликованные строки и публикует их в RabbitMQ, потом проставляет `published_at`. Если RabbitMQ недоступен или процесс падает между коммитом и публикацией, событие не теряется: строка остаётся неопубликованной и уходит на следующей итерации. `FOR UPDATE SKIP LOCKED` позволяет запустить несколько relay без двойной обработки пачки.

Доставка **at-least-once**: если процесс упал после публикации, но до отметки, событие уйдёт повторно. Поэтому consumer идемпотентен (см. ниже).

### Идемпотентность
- **API.** Уникальный индекс на `idempotency_key` и хэш тела запроса. Гонку двух одновременных запросов решает база (`IntegrityError` → вернуть существующий платёж), а не проверка «прочитал, потом записал».
- **Consumer.** Списание выполняется условным `UPDATE … WHERE status = 'pending'`: повторно доставленное сообщение не спишет деньги второй раз, даже если дубли обрабатывают два consumer'а одновременно. Webhook отправляется, только если `webhook_delivered_at` пуст. Ошибка webhook'а не откатывает результат платежа, а повтор не списывает заново.

### Retry и DLQ
Consumer делает до 3 попыток с экспоненциальной задержкой (1 с, 2 с, 4 с). После последней неудачи сообщение отклоняется без возврата в очередь, и RabbitMQ сам перекладывает его в `payments.new.dlq` через dead-letter exchange (`x-dead-letter-exchange` на `payments.new`). Сообщения из DLQ можно разобрать и переотправить.

Отказ шлюза (10% платежей) — это бизнес-результат (`status=failed`, клиент получает webhook), а не ошибка для ретрая. Ретраятся только сбои инфраструктуры: недоступная БД, ошибка webhook'а.

### Аутентификация
Статический ключ в `X-API-Key` для всех эндпоинтов, сравнение через `secrets.compare_digest` (без утечки по времени).

## Структура

| Файл | Назначение |
|---|---|
| `app/api.py` | FastAPI: эндпоинты, проверка ключа, запуск relay |
| `app/services.py` | создание платежа + outbox в одной транзакции, идемпотентность |
| `app/outbox.py` | relay из таблицы outbox в RabbitMQ |
| `app/broker.py` | топология RabbitMQ: exchange, очередь, DLX, DLQ |
| `app/consumer.py` | обработчик сообщений: ретраи и отправка в DLQ |
| `app/processing.py` | эмуляция шлюза, смена статуса, webhook (без кода брокера, тестируется напрямую) |
| `alembic/` | миграции: таблицы `payments` и `outbox` |

## Тесты

```bash
uv sync && uv run pytest
```

14 тестов на SQLite, без внешних сервисов: идемпотентность (тот же ключ, другой ключ, другое тело), ключ API, валидация, outbox (публикация и сохранение события при падении брокера), повторная доставка без двойного списания и двойного webhook'а, падение webhook'а без повторного списания, ретраи и отправка в DLQ, подтверждение после временного сбоя.

Сквозной сценарий проверен в `docker compose`: платёж проходит, webhook доставляется, при `FAIL_RATE=1` сообщение после трёх попыток попадает в `payments.new.dlq`.
