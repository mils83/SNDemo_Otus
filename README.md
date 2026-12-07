# Социальная сеть: базовый скелет (ДЗ)

Приложение - монолит на FastAPI, база данных - PostgreSQL. С базой оно работает через драйвер `psycopg2`, без ORM.

## Требования

- Docker и Docker Compose
- Python 3.10+

## Запуск приложения

### 1. Стек в Docker

Команды выполняются из корня проекта.

Обычный запуск, без реплик:

```bash
docker-compose up -d --build
```

Поднимается весь стек: PostgreSQL на `localhost:5432` (скрипт инициализации выполнится автоматически), Redis на `localhost:6379` и приложение на `http://localhost:8000`. Для ДЗ «Лента» этого достаточно - подробности в разделе ниже.

Кластер с двумя репликами:

```bash
docker compose -f docker-compose.replication.yml up -d
```

Структура кластера:

- мастер `social_master:5432`;
- streaming-реплики:
  - `social_replica1:5433` (`replica_a`);
  - `social_replica2:5434` (`replica_b`).

В кластерных compose-файлах включены `POSTGRES_HOST_AUTH_METHOD: trust` и trust-доступ для роли `replicator`. Это осознанная настройка для лабораторной. В реальном окружении так делать нельзя: нужны SCRAM и отдельный `pg_hba`.

Приложение будет доступно по адресу `http://localhost:8000`, документация Swagger UI - по адресу `http://localhost:8000/docs`.

### 2. Зависимости Python

Если запускаете приложение локально, поставьте зависимости. Лучше в виртуальном окружении:

```bash
python -m venv venv
source venv/bin/activate  # для Windows: venv\Scripts\activate
pip install -r requirements.txt
```

### 3. Запуск приложения

```bash
python main.py
```

В режиме кластера с двумя репликами:

```bash
DB_HOST='localhost' REPLICA_URLS='localhost:5433,localhost:5434' venv/Scripts/python.exe main.py
```

## ДЗ «Лента постов от друзей» (кэширование)

Лента постов друзей - последние 1000, новые сверху - собирается и хранится в Redis, а читается из кэша. Новый пост сразу расходится по лентам друзей автора (fan-out). Кэш инвалидируется на все события: создание, обновление и удаление поста, добавление и удаление друга. Если ключа ленты нет, она перестраивается из БД лениво; кроме того, есть скрипт для явной перестройки.

Запуск - `docker-compose up -d --build`: поднимаются db, redis и app (см. выше). Служебные скрипты выполняются внутри контейнера приложения:

```bash
# тестовые данные (1 млн анкет, дружбы и посты из posts.txt Otus)
docker compose exec app python scripts/generate_data.py
docker compose exec app python scripts/generate_posts.py --users 1000 --friends 10

# перестройка кэшей лент из БД
docker compose exec app python scripts/rebuild_feeds.py [--user-id N]

# сквозная верификация (13 сценариев: инвалидация, холодный ключ, лимит 1000,
# формы UUID, граница 1000 в SQL-fallback, удаление на полной ленте).
# ВНИМАНИЕ: скрипт очищает Redis (FLUSHDB) - только для тестового контура.
docker compose exec app python scripts/verify_feed.py

# замер «лента из кэша vs SQL»
docker compose exec app python scripts/measure_feed.py --requests 200
```

Новые эндпоинты (Bearer JWT, Swagger UI: `http://localhost:8000/docs`):

- `PUT /friend/add/{user_id}` (алиас `/friend/set/{user_id}`)
- `PUT /friend/delete/{user_id}`
- `POST /post/create`
- `PUT /post/update`
- `PUT /post/delete/{id}`
- `GET /post/get/{id}`
- `GET /post/feed?offset=0&limit=10`

`init.sql` создаёт таблицы `friends` и `posts` только на свежем volume. Если база осталась от предыдущих ДЗ, примените идемпотентную миграцию:

```bash
docker compose exec -T db psql -U postgres -d social_network < scripts/feed_schema.sql
```

Redis работает без persistence. После рестарта контейнера кэш пустой, и ленты перестраиваются из БД лениво или скриптом `rebuild_feeds.py`.

При запуске приложения вне Docker (`python main.py`) PostgreSQL и Redis должны быть доступны. По умолчанию приложение использует `localhost:5432` и `redis://localhost:6379/0`; адреса переопределяются переменными окружения `DB_HOST` и `REDIS_URL`.

## ДЗ «Лента постов от друзей» (кэширование)

Лента постов друзей (последние 1000, новые сверху) формируется и хранится
в Redis и читается из кэша; при записи поста он рассылается в ленты друзей
(fan-out), инвалидация — на все события (create/update/delete поста,
add/delete друга). Перестройка кэшей из БД — ленивая при промахе и явная
скриптом. Отчёт: [docs/reports/report_feed.md](docs/reports/report_feed.md).

Запуск — `docker-compose up -d --build` (стек db + redis + app, см. выше).
Служебные скрипты выполняются внутри контейнера приложения:

```bash
# тестовые данные (1 млн анкет + дружбы и посты из posts.txt Otus)
docker compose exec app python scripts/generate_data.py
docker compose exec app python scripts/generate_posts.py --users 1000 --friends 10

# перестройка кэшей лент из БД
docker compose exec app python scripts/rebuild_feeds.py [--user-id N]

# сквозная верификация (13 сценариев: инвалидация, холодный ключ, лимит 1000,
# формы UUID, граница 1000 в SQL-fallback, удаление на полной ленте).
# ВНИМАНИЕ: скрипт очищает Redis (FLUSHDB) — только для тестового контура.
docker compose exec app python scripts/verify_feed.py

# замер «лента из кэша vs SQL»
docker compose exec app python scripts/measure_feed.py --requests 200
```

Новые endpoints (Bearer JWT, Swagger UI: `http://localhost:8000/docs`):
`PUT /friend/add/{user_id}` (алиас `/friend/set/{user_id}`),
`PUT /friend/delete/{user_id}`, `POST /post/create`, `PUT /post/update`,
`PUT /post/delete/{id}`, `GET /post/get/{id}`,
`GET /post/feed?offset=0&limit=10`.

`init.sql` создаёт таблицы `friends`/`posts` только на свежем volume. Если база
осталась от предыдущих ДЗ, примените идемпотентную миграцию:

```bash
docker compose exec -T db psql -U postgres -d social_network < scripts/feed_schema.sql
```

Redis работает без persistence — рестарт контейнера даёт холодный кэш, ленты
перестраиваются из БД лениво (или скриптом `rebuild_feeds.py`).

При запуске приложения вне Docker (`python main.py`) нужны доступные
PostgreSQL и Redis; по умолчанию используются `localhost:5432` и
`redis://localhost:6379/0` (переопределяются env `DB_HOST`, `REDIS_URL`).

## Тестирование через Postman

1. Импортируйте файл `postman_collection.json` в Postman.
2. Выполните запрос **"1. Register User"** - он создаст анкету.
3. Выполните запрос **"2. Login"**. Скрипт в Postman сам сохранит полученный токен в переменные коллекции.
4. Выполните запрос **"3. Get User by ID"**, чтобы посмотреть анкету. Bearer-токен подставится в заголовки автоматически.
