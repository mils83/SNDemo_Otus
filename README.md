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

## ДЗ «Онлайн-обновление ленты» (WebSocket + RabbitMQ)

Fan-out ленты стал отложенным: `POST /post/create` пишет пост в PostgreSQL и
публикует событие в RabbitMQ; отдельный воркер материализует Redis-ленты друзей
и рассылает per-user события; отдельный WebSocket-сервис доставляет их
подписчикам канала `/post/feed/posted` (спецификация `asyncapi.json` Otus,
сообщение `{postId, postText, author_user_id}`, авторизация — Bearer JWT от
`/login`). Доставка только целевым пользователям: topic-обменник `ws.events`
и routing key `post.<user_id>`, exclusive auto-delete очередь на каждое
соединение. «Эффект Леди Гаги»: у автора больше 500 друзей — fan-out режется
на чанки по 100 друзей и разбирается несколькими воркерами параллельно.
Если RabbitMQ недоступен, API не падает: публикация откатывается на прежний
синхронный fan-out.

```bash
# весь стек, включая мониторинг (Prometheus + Grafana)
docker compose --profile monitoring up -d --build

# масштабирование WS-сервиса и воркеров
docker compose up -d --scale ws=3 --scale worker=4
```

| Сервис | Адрес (локально) | Назначение |
| --- | --- | --- |
| app (REST API) | http://localhost:8000 | FastAPI, Swagger UI `/docs` |
| ws (WebSocket) | ws://localhost:8001-8003/post/feed/posted | канал обновления ленты |
| rabbitmq | localhost:5672, UI http://localhost:15672 | брокер (social/social) |
| prometheus | http://localhost:9090 | метрики брокера/API/воркера/WS |
| grafana | http://localhost:3000 (admin/admin) | дашборд «Online feed» |

WebSocket-подключение (заголовок handshake):

```
Authorization: Bearer <access_token>
```

Служебные скрипты выполняются внутри контейнера приложения (их дефолты
рассчитаны на имена сервисов compose: `API_URL=http://localhost:8000`,
`WS_URL=ws://ws:8000/post/feed/posted`). При запуске скриптов вне Docker
задайте их явно: `API_URL=http://localhost:8000` и
`WS_URL=ws://localhost:8001/post/feed/posted`.

Служебные скрипты выполняются внутри контейнера приложения:

```bash
# сквозная проверка доставки (B/C получают событие, D — нет; две вкладки;
# offline-клиент; невалидный токен)
docker compose exec app python scripts/verify_ws.py

# проверка ленты с учётом отложенного fan-out и «поздних» событий (15 сценариев)
docker compose exec app python scripts/verify_feed.py

# замер chunked fan-out селебрити (запустить дважды с разным числом воркеров)
docker compose up -d --scale worker=1 worker
docker compose exec app python scripts/lady_gaga_fanout.py --friends 30000 --worker-replicas 1 --out scripts/data/lady_gaga_1.json
docker compose up -d --scale worker=4 worker
docker compose exec app python scripts/lady_gaga_fanout.py --friends 30000 --worker-replicas 4 --out scripts/data/lady_gaga_4.json

# замер масштабируемости WS (внутри compose-сети имена реплик social-ws-1..N)
docker compose up -d --scale ws=1 ws
docker compose exec app python scripts/ws_load.py --targets social-ws-1:8000 --clients 300 --posts 3 --out scripts/data/ws_1.json
docker compose up -d --scale ws=3 ws
docker compose exec app python scripts/ws_load.py --targets social-ws-1:8000,social-ws-2:8000,social-ws-3:8000 --clients 300 --posts 3 --out scripts/data/ws_3.json

# графики замеров (PNG в scripts/data/img/, потом перенести в docs/reports/img/)
docker compose exec app python scripts/plot_online_feed.py \
  --lady-json-1 scripts/data/lady_gaga_1.json --lady-json-4 scripts/data/lady_gaga_4.json \
  --ws-json-1 scripts/data/ws_1.json --ws-json-3 scripts/data/ws_3.json \
  --outdir scripts/data/img/
```

Проверка fallback: `docker compose stop rabbitmq`, затем
`docker compose exec app python scripts/verify_ws.py --expect-fallback`
(пост создаётся, лента обновляется синхронно), потом `docker compose start rabbitmq`.

Лабораторные упрощения, как и в прошлых ДЗ: креды RabbitMQ `social/social` и
Grafana `admin/admin` заданы в compose. Первый запуск на новом хосте: если
каталоги `monitoring/` смонтировались с правами без read для контейнеров
(`permission denied` в логах Grafana), выполните `chmod -R a+rX monitoring`.

Отчёт с замерами, графиками и описанием масштабирования RabbitMQ:
[docs/reports/report_online_feed.md](docs/reports/report_online_feed.md).

## Тестирование через Postman

1. Импортируйте файл `postman_collection.json` в Postman.
2. Выполните запрос **"1. Register User"** - он создаст анкету.
3. Выполните запрос **"2. Login"**. Скрипт в Postman сам сохранит полученный токен в переменные коллекции.
4. Выполните запрос **"3. Get User by ID"**, чтобы посмотреть анкету. Bearer-токен подставится в заголовки автоматически.
