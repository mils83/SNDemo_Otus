# Социальная сеть: Базовый скелет (ДЗ)

Проект представляет собой монолитное приложение на FastAPI с базой данных PostgreSQL.
В качестве доступа к БД используется чистый драйвер `psycopg2` (без ORM).

## Требования

- Docker и Docker Compose
- Python 3.10+

## Запуск приложения

1. **Запуск стека в Docker:**

Выполните команду в корне проекта:

*Для запуска в одиночном режиме:*

  ```bash
  docker-compose up -d --build
  ```

Поднимается весь стек: PostgreSQL (`localhost:5432`, скрипт инициализации
выполняется автоматически), Redis (`localhost:6379`) и приложение
(`http://localhost:8000`). Для ДЗ «Лента» этого достаточно — см. раздел ниже.

*Для запуска в режиме кластера с 2-мя репликами:*

```bash
docker compose -f docker-compose.replication.yml up -d
```

2. **Установка зависимостей Python:**
   Рекомендуется использовать виртуальное окружение:

    ```bash
    python -m venv venv
    source venv/bin/activate  # для Windows: venv\Scripts\activate
    pip install -r requirements.txt
    ```

3. **Запуск приложения:**

    ```bash
    python main.py
    ```
  
  В режиме кластера с двумя репликами:

  ```bash
  DB_HOST='localhost' REPLICA_URLS='localhost:5433,localhost:5434' venv/Scripts/python.exe main.py
  ```

Структура кластера:

- мастер `social_master:5432`
- streaming-реплики
  - `social_replica1:5433` (`replica_a`)
  - `social_replica2:5434` (`replica_b`)

Примечание: в кластерных compose-файлах настроены `POSTGRES_HOST_AUTH_METHOD: trust`
и trust-доступ для роли `replicator` — осознанная лабораторная настройка,
в реальном окружении её использовать нельзя (SCRAM + отдельный pg_hba).

   Приложение будет доступно по адресу: `http://localhost:8000`
   Документация Swagger UI: `http://localhost:8000/docs`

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

## ДЗ «Масштабируемая подсистема диалогов» (Citus)

Личные сообщения хранятся в распределённой таблице `messages` на кластере
Citus (координатор + 2 воркера, 8 шардов по ключу `dialog_id` — отсортированной
паре пользователей). Запись и чтение диалога — single-shard запросы, третий
воркер (`profile: scale`) позволяет показать решардинг без даунтайма под
нагрузкой. Отчёт с таблицами, графиками и скриншотами Grafana:
[docs/reports/report_dialog.md](docs/reports/report_dialog.md).

```bash
# координатор + 2 воркера + redis + app (coordinator:5432, app:8000)
docker compose -f docker-compose.citus.yml up -d --build

# полный стенд: третий воркер и мониторинг
docker compose -f docker-compose.citus.yml --profile scale --profile monitoring up -d --build
```

Свежий volume инициализируется `init.sql` и `scripts/dialog_schema.sql`
автоматически. Для существующего volume идемпотентная схема применяется вручную:

```bash
docker compose -f docker-compose.citus.yml exec -T coordinator \
  psql -U postgres -d social_network < scripts/dialog_schema.sql
```

Endpoints (Bearer JWT; Swagger UI: `http://localhost:8000/docs`):

- `POST /dialog/{user_id}/send`, body `{"text": "..."}` — отправить сообщение;
  400 — самому себе, 404 — получатель не найден.
- `GET /dialog/{user_id}/list` — диалог с пользователем, хронологически:
  массив `{"from": str, "to": str, "text": str}`; пустой диалог — `[]`.

Тесты (внутри контейнера `app`, там смонтированы `tests/`):

```bash
docker compose -f docker-compose.citus.yml exec app python -m pytest tests/ -v
```

Нагрузка, снимки кластера, графики и демонстрация решардинга:

```bash
# непрерывная нагрузка send/list, CSV-метрики по секундам
docker compose -f docker-compose.citus.yml exec app \
  python scripts/dialog_load.py --seconds 120 --pairs 4 --out scripts/data/load.csv

# решардинг: добавит worker3, запустит нагрузку, выполнит ребаланс и проверит
# zero-errors / отсутствие потерь / размещение 3/3/2 / рост sequence.
# Пишет summary, CSV нагрузки и снимки before/after.
docker compose -f docker-compose.citus.yml exec app \
  python scripts/reshard_demo.py --seconds 120 --out scripts/data/reshard_summary.json

# демонстрация «эффекта Леди Гаги»: JSON {shardid: count} для графика
docker compose -f docker-compose.citus.yml exec app \
  python scripts/lady_gaga_stats.py --messages 20 --out scripts/data/lady_gaga.json

# графики в scripts/data/img/ (scripts/ смонтирован в контейнер; окно
# ребаланса берётся из summary, JSON Леди Гаги — из шага выше)
docker compose -f docker-compose.citus.yml exec app \
  python scripts/plot_report.py --load scripts/data/reshard_load.csv \
  --summary scripts/data/reshard_summary.json \
  --before scripts/data/stats_before.json --after scripts/data/stats_after.json \
  --lady-json scripts/data/lady_gaga.json --outdir scripts/data/img/
```

Мониторинг: Prometheus — `http://localhost:9090`, Grafana —
`http://localhost:3000` (вход `admin/admin`), дашборд `Citus cluster`.

`POSTGRES_HOST_AUTH_METHOD: trust`, пароли `postgres/postgres` и `admin/admin`
у Grafana — осознанные лабораторные упрощения, как и в replication-стеке; в
реальном окружении нужны SCRAM и секреты. У всех узлов включён
`wal_level=logical` — обязательное условие онлайн-переноса шардов rebalancer'ом.

## Тестирование через Postman

1. Импортируйте файл `postman_collection.json` в Postman.
2. Выполните запрос **"1. Register User"** для создания анкеты.
3. Выполните запрос **"2. Login"**. Скрипт в Postman автоматически сохранит полученный токен в переменные коллекции.
4. Выполните запрос **"3. Get User by ID"** для просмотра анкеты (в заголовках уже подставится Bearer токен).
