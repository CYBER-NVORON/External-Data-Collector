# External Data Collector

MVP-система для постановки задач на сбор данных, асинхронного парсинга (включая динамические страницы через Selenium), потоковой передачи результатов через Kafka и сохранения в PostgreSQL.

## Архитектура

Сервисы:

- `api` (FastAPI): CRUD задач, enqueue в RabbitMQ, просмотр результатов, healthcheck.
- `selenium_worker`: consumer RabbitMQ, scraping (`dynamic` через Selenium, `static` через requests/bs4), publish событий в Kafka, retry + DLQ.
- `data_processor`: consumer Kafka (`crawler.results`, `crawler.task_events`), нормализация, запись в PostgreSQL, обновление статусов задач.

Инфраструктура:

- PostgreSQL
- RabbitMQ + Management UI
- Kafka + Zookeeper
- Selenium Standalone Chrome

Поток данных:

1. `POST /api/v1/tasks` -> запись задачи в `tasks` (status=`pending`).
2. `POST /api/v1/tasks/{id}/enqueue` -> публикация сообщения в `crawler.tasks`, status=`queued`.
3. Worker читает задачу из RabbitMQ, собирает данные, публикует item-события в `crawler.results`, затем `task_finished`/`task_failed` в `crawler.task_events`.
4. Processor читает Kafka, пишет `results`, обновляет `tasks.status` (`processing`/`done`/`failed`).

## Быстрый запуск

1. Подготовить env:

```bash
cp .env.example .env
```

2. Поднять все сервисы:

```bash
docker compose up --build
```

3. Проверить API:

- Swagger: `http://localhost:8000/docs`
- Health: `http://localhost:8000/health`

## Примеры API (curl)

Создать задачу:

```bash
curl -X POST "http://localhost:8000/api/v1/tasks" \
  -H "Content-Type: application/json" \
  -d '{
    "url": "https://books.toscrape.com/",
    "parser_type": "static",
    "source_name": "books.toscrape",
    "selectors": {
      "items": "article.product_pod",
      "title": "h3 a",
      "price": "p.price_color",
      "link": "h3 a"
    }
  }'
```

Поставить задачу в очередь:

```bash
curl -X POST "http://localhost:8000/api/v1/tasks/1/enqueue"
```

Получить задачу:

```bash
curl "http://localhost:8000/api/v1/tasks/1"
```

Список задач:

```bash
curl "http://localhost:8000/api/v1/tasks?status=queued&limit=20&offset=0"
```

Результаты задачи:

```bash
curl "http://localhost:8000/api/v1/tasks/1/results?limit=20&offset=0"
```

## RabbitMQ UI и Kafka

RabbitMQ Management UI:

- URL: `http://localhost:15672`
- Login/password: `guest` / `guest`
- Основные очереди: `crawler.tasks`, `crawler.tasks.dlq`

Проверка Kafka топиков:

```bash
docker compose exec kafka kafka-topics --bootstrap-server kafka:9092 --list
```

Чтение событий результатов:

```bash
docker compose exec kafka kafka-console-consumer --bootstrap-server kafka:9092 --topic crawler.results --from-beginning
```

Чтение событий статусов задач:

```bash
docker compose exec kafka kafka-console-consumer --bootstrap-server kafka:9092 --topic crawler.task_events --from-beginning
```

## Модель данных

### `tasks`

- `id BIGSERIAL PK`
- `url TEXT NOT NULL`
- `parser_type TEXT NOT NULL` (`static|dynamic`)
- `source_name TEXT NULL`
- `status TEXT NOT NULL` (`pending|queued|processing|done|failed`)
- `selectors JSONB NULL`
- `meta JSONB NULL`
- `error_message TEXT NULL`
- `created_at TIMESTAMPTZ NOT NULL`
- `updated_at TIMESTAMPTZ NOT NULL`

Индексы: `status`, `created_at`

### `results`

- `id BIGSERIAL PK`
- `task_id BIGINT FK -> tasks.id`
- `fetched_at TIMESTAMPTZ NOT NULL`
- `url TEXT NOT NULL`
- `title TEXT NULL`
- `price NUMERIC NULL`
- `link TEXT NULL`
- `data JSONB NOT NULL`
- `created_at TIMESTAMPTZ NOT NULL`

Индекс: `task_id`

## Переменные окружения

- `POSTGRES_DSN` - DSN подключения к PostgreSQL.
- `RABBIT_URL` - URL подключения к RabbitMQ.
- `KAFKA_BOOTSTRAP_SERVERS` - список Kafka brokers.
- `QUEUE_NAME` - имя очереди задач RabbitMQ (по умолчанию `crawler.tasks`).
- `KAFKA_TOPIC_RESULTS` - Kafka topic для item-событий.
- `KAFKA_TOPIC_TASK_EVENTS` - Kafka topic для событий статуса задачи.
- `KAFKA_CONSUMER_GROUP` - consumer group процессора.
- `SELENIUM_REMOTE_URL` - URL Selenium Remote WebDriver.
- `LOG_LEVEL` - уровень логирования (`INFO`/`ERROR` и т.п.).
- `RABBIT_MAX_RETRIES` - максимум retry попыток в воркере.
- `WORKER_PAGE_LOAD_WAIT_SECONDS` - ожидание после открытия страницы перед извлечением.

## Логика retry/DLQ

- Количество попыток хранится в header `x-attempts`.
- При временной ошибке воркер переотправляет сообщение в очередь с `x-attempts + 1`.
- После исчерпания попыток сообщение отправляется в `crawler.tasks.dlq`, а в Kafka публикуется `task_failed`.
