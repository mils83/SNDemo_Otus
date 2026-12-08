# Социальная сеть: учебный проект (ДЗ)

Приложение — монолит на FastAPI. Данные хранит PostgreSQL под управлением Citus
(координатор и воркеры); приложение работает с ним через драйвер `psycopg2`, без ORM.

## Требования

- Docker и Docker Compose 2.20+
- Python 3.10+ — если запускаете приложение без Docker

## Запуск приложения

### Стек в Docker

Команды выполняются из корня проекта. Основной стек — Citus (координатор и два
воркера), Redis, RabbitMQ, API, воркер ленты и WebSocket-сервис. Prometheus и Grafana
подключаются профилем `monitoring`:

```bash
# без мониторинга
docker compose up -d --build

# весь стек, включая Prometheus и Grafana
docker compose --profile monitoring up -d --build
```

| Сервис | Адрес (локально) | Назначение |
| --- | --- | --- |
| app (REST API) | http://localhost:8000 | FastAPI, Swagger UI `/docs` |
| coordinator | localhost:5432 | координатор Citus; здесь `users/friends/posts`, `messages` распределена |
| redis | localhost:6379 | кэш ленты |
| rabbitmq | localhost:5672, UI http://localhost:15672 | брокер (social/social) |
| ws (WebSocket) | ws://localhost:8001-8003/post/feed/posted | канал обновления ленты |
| prometheus | http://localhost:9090 | метрики Citus, RabbitMQ, API, воркера и WS |
| grafana | http://localhost:3000 (admin/admin) | дашборды «Citus cluster» и «Online feed» |

Третий воркер для демонстрации решардинга поднимается профилем `scale`:

```bash
docker compose --profile scale --profile monitoring up -d
```

Свежий volume инициализируется `init.sql` и `scripts/dialog_schema.sql` автоматически.
Стек работает на PostgreSQL 17 (образ Citus 14.2). Для чистой инициализации Citus
удалите только его volume (см. раздел «Обновление с прошлых стендов»).

Кластер с двумя streaming-репликами — отдельный стенд:

```bash
docker compose -f docker-compose.replication.yml up -d
```

- мастер `social_master:5432`;
- реплики `social_replica1:5433` (`replica_a`) и `social_replica2:5434` (`replica_b`).

В кластерных compose-файлах включены `POSTGRES_HOST_AUTH_METHOD: trust` и trust-доступ
для роли `replicator`. Для лабораторной это осознанное упрощение; в реальном окружении
нужны SCRAM и отдельный `pg_hba`.

### Зависимости и локальный запуск

```bash
python -m venv venv
source venv/bin/activate  # для Windows: venv\Scripts\activate
pip install -r requirements.txt
python main.py
```

С двумя репликами:

```bash
DB_HOST='localhost' REPLICA_URLS='localhost:5433,localhost:5434' venv/Scripts/python.exe main.py
```

## ДЗ «Лента постов от друзей» (кэширование)

Лента друзей — последние 1000 постов, новые сверху — собирается и хранится в Redis, а
читается из кэша. При создании поста он сразу расходится по лентам друзей (fan-out).
Кэш инвалидируется на все события: создание, обновление и удаление поста, добавление и
удаление друга. Если ключа ленты нет, она перестраивается из БД лениво; кроме того, есть
скрипт для явной перестройки. Подробности и замеры — в
[отчёте](docs/reports/report_feed.md).

Служебные скрипты выполняются внутри контейнера приложения:

```bash
# тестовые данные: 1 млн анкет, дружбы и посты из posts.txt Otus
docker compose exec app python scripts/generate_data.py
docker compose exec app python scripts/generate_posts.py --users 1000 --friends 10

# перестройка кэшей лент из БД
docker compose exec app python scripts/rebuild_feeds.py [--user-id N]

# замер «лента из кэша vs SQL»
docker compose exec app python scripts/measure_feed.py --requests 200
```

Эндпоинты (Bearer JWT, Swagger UI: `http://localhost:8000/docs`):

- `PUT /friend/add/{user_id}` (алиас `/friend/set/{user_id}`)
- `PUT /friend/delete/{user_id}`
- `POST /post/create`
- `PUT /post/update`
- `PUT /post/delete/{id}`
- `GET /post/get/{id}`
- `GET /post/feed?offset=0&limit=10`

`init.sql` создаёт таблицы `friends` и `posts` только на свежем volume. Если база осталась
от предыдущих ДЗ, примените идемпотентную миграцию:

```bash
docker compose exec -T coordinator psql -U postgres -d social_network < scripts/feed_schema.sql
```

Redis работает без persistence: после рестарта контейнера кэш пустой, и ленты
перестраиваются из БД лениво или скриптом `rebuild_feeds.py`.

При запуске вне Docker (`python main.py`) PostgreSQL и Redis должны быть доступны на
`localhost:5432` и `redis://localhost:6379/0`; адреса переопределяются переменными
окружения `DB_HOST` и `REDIS_URL`.

## ДЗ «Масштабируемая подсистема диалогов» (Citus)

Личные сообщения хранятся в распределённой таблице `messages` на кластере Citus
(координатор + 2 воркера, 8 шардов по ключу `dialog_id` — отсортированной паре
пользователей). Запись и чтение диалога — single-shard запросы, третий воркер
(`profile: scale`) позволяет показать решардинг без даунтайма под нагрузкой. Отчёт с
таблицами, графиками и скриншотами Grafana:
[docs/reports/report_dialog.md](docs/reports/report_dialog.md).

Стенд входит в основной compose, отдельный запуск не нужен. Свежий volume
инициализируется `init.sql` и `scripts/dialog_schema.sql` автоматически. Для
существующего volume идемпотентная схема применяется вручную:

```bash
docker compose exec -T coordinator psql -U postgres -d social_network < scripts/dialog_schema.sql
```

Эндпоинты (Bearer JWT; Swagger UI: `http://localhost:8000/docs`):

- `POST /dialog/{user_id}/send`, body `{"text": "..."}` — отправить сообщение; 400 — самому
  себе, 404 — получатель не найден.
- `GET /dialog/{user_id}/list` — диалог с пользователем, хронологически: массив
  `{"from": str, "to": str, "text": str}`; пустой диалог — `[]`.

Тесты запускаются внутри контейнера `app` (там смонтированы `tests/`):

```bash
docker compose exec app python -m pytest tests/ -v
```

Нагрузка, снимки кластера, графики и демонстрация решардинга:

```bash
# непрерывная нагрузка send/list, CSV-метрики по секундам
docker compose exec app \
  python scripts/dialog_load.py --seconds 120 --pairs 4 --out scripts/data/load.csv

# решардинг: добавит worker3, запустит нагрузку, выполнит ребаланс и проверит
# zero-errors / отсутствие потерь / размещение 3/3/2 / рост sequence.
# Пишет summary, CSV нагрузки и снимки before/after.
docker compose exec app \
  python scripts/reshard_demo.py --seconds 120 --out scripts/data/reshard_summary.json

# демонстрация «эффекта Леди Гаги»: JSON {shardid: count} для графика
docker compose exec app \
  python scripts/lady_gaga_stats.py --messages 20 --out scripts/data/lady_gaga.json

# графики в scripts/data/img/ (окно ребаланса берётся из summary,
# JSON Леди Гаги — из шага выше)
docker compose exec app \
  python scripts/plot_report.py --load scripts/data/reshard_load.csv \
  --summary scripts/data/reshard_summary.json \
  --before scripts/data/stats_before.json --after scripts/data/stats_after.json \
  --lady-json scripts/data/lady_gaga.json --outdir scripts/data/img/
```

Мониторинг: Prometheus — `http://localhost:9090`, Grafana — `http://localhost:3000`
(вход `admin/admin`), дашборд `Citus cluster`. Prometheus и Grafana поднимаются профилем
`monitoring`. Цель `exporter-worker3` появляется только с профилем `scale`; до этого она
ожидаемо `down`.

`POSTGRES_HOST_AUTH_METHOD: trust`, пароли `postgres/postgres` и `admin/admin` у Grafana —
осознанные лабораторные упрощения, как и в replication-стеке; в реальном окружении нужны
SCRAM и секреты. У всех узлов включён `wal_level=logical` — обязательное условие
онлайн-переноса шардов rebalancer'ом.

## ДЗ «Онлайн-обновление ленты» (WebSocket + RabbitMQ)

Пост больше не рассылается по лентам в обработчике запроса. `POST /post/create` сохраняет
его в PostgreSQL и публикует событие в RabbitMQ; отдельный воркер материализует ленты
друзей, а отдельный WebSocket-сервис доставляет уведомления подписчикам канала
`/post/feed/posted`. Формат сообщения — по `asyncapi.json` Otus:
`{postId, postText, author_user_id}`, авторизация — Bearer JWT от `/login`.

Событие получают только друзья автора: topic-обменник `ws.events`, routing key
`post.<user_id>`, отдельная очередь на каждое соединение. Если у автора больше 500 друзей,
fan-out режется на чанки по 100 и разбирается несколькими воркерами параллельно. Когда
RabbitMQ недоступен, API переходит на прежний синхронный fan-out, а не отвечает ошибкой.

```bash
# масштабирование WS-сервиса и воркеров
docker compose up -d --scale ws=3 --scale worker=4
```

При подключении к WebSocket передайте токен в заголовке handshake:

```
Authorization: Bearer <access_token>
```

Скрипты запускаются внутри контейнера `app`; их дефолты рассчитаны на имена сервисов
compose (`API_URL=http://localhost:8000`, `WS_URL=ws://ws:8000/post/feed/posted`). Вне
Docker задайте их явно: `API_URL=http://localhost:8000` и
`WS_URL=ws://localhost:8001/post/feed/posted`.

```bash
# сквозная проверка доставки: B/C получают событие, D — нет; две вкладки;
# offline-клиент; невалидный токен
docker compose exec app python scripts/verify_ws.py

# проверка ленты с учётом отложенного fan-out и «поздних» событий (15 сценариев)
docker compose exec app python scripts/verify_feed.py

# замер chunked fan-out селебрити: прогон на 1 и на 4 воркерах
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

Проверка fallback: остановите брокер, запустите `verify_ws.py --expect-fallback`, затем
верните брокер. Пост создаётся, лента обновляется синхронно.

```bash
docker compose stop rabbitmq
docker compose exec app python scripts/verify_ws.py --expect-fallback
docker compose start rabbitmq
```

Лабораторные упрощения, как и в прошлых ДЗ: креды RabbitMQ `social/social` и Grafana
`admin/admin` заданы в compose. Если после первого запуска на новом хосте Grafana пишет
`permission denied` при чтении провижининга, выдайте доступ к каталогам:
`chmod -R a+rX monitoring`.

Отчёт с замерами, графиками и описанием масштабирования RabbitMQ:
[docs/reports/report_online_feed.md](docs/reports/report_online_feed.md).

## ДЗ «Применение In-Memory СУБД» (Tarantool)

Модуль диалогов переведён на Tarantool: сообщения хранятся в memtx-space `messages`
(WAL включён), а логика — канонический ключ диалога, проверка «не себе», порядок и
выборка — живёт в Lua-процедурах `dialog_send`, `dialog_list`, `dialog_import`,
`dialog_count`. Python вызывает только процедуры через коннектор, прямых операций
со space'ами нет. Tarantool входит в общий стек (порт `3301`), `app` стартует только
после его healthcheck.

По умолчанию диалоги работают через Tarantool. Прежний SQL-путь к Citus оставлен как
baseline для сравнения и включается переменной окружения:

```bash
# baseline: SQL/Citus
DIALOGS_BACKEND=postgres docker compose up -d app
# обратно на Tarantool (по умолчанию)
docker compose up -d app
```

Проверки и замеры (внутри контейнера `app`):

```bash
# сценарии API: обе стороны, пустой диалог, 400/404, пустой текст
docker compose exec app python scripts/verify_dialogs.py

# проверка WAL: seed -> рестарт Tarantool -> check
docker compose exec app python scripts/verify_dialogs.py --phase seed
docker compose restart tarantool
docker compose exec app python scripts/verify_dialogs.py --phase check

# 503 при остановленном хранилище
docker compose stop tarantool
docker compose exec app python scripts/verify_dialogs.py --expect-503
docker compose start tarantool

# перенос истории из Citus в Tarantool (идемпотентно)
docker compose exec app python scripts/migrate_dialogs.py

# основной замер send+list на каждом бэкенде (по 120 с)
# baseline: SQL/Citus
DIALOGS_BACKEND=postgres docker compose up -d app
docker compose exec app python scripts/dialog_load.py --seconds 120 --pairs 4 --out scripts/data/load_pg.csv
docker compose exec app python scripts/dialog_read_bench.py --messages 1000 --seconds 30 --threads 4 --out scripts/data/read_pg.json
docker compose exec app python scripts/dialog_read_bench.py --messages 100 --seconds 20 --threads 4 --out scripts/data/read_pg_100.json

# Tarantool (по умолчанию)
docker compose up -d app
docker compose exec app python scripts/dialog_load.py --seconds 120 --pairs 4 --out scripts/data/load_tt.csv
docker compose exec app python scripts/dialog_read_bench.py --messages 1000 --seconds 30 --threads 4 --out scripts/data/read_tt.json
docker compose exec app python scripts/dialog_read_bench.py --messages 100 --seconds 20 --threads 4 --out scripts/data/read_tt_100.json

# графики «до/после»
docker compose exec app python scripts/plot_in_memory.py \
  --load-pg scripts/data/load_pg.csv --load-tt scripts/data/load_tt.csv \
  --read-pg scripts/data/read_pg.json --read-tt scripts/data/read_tt.json \
  --read-pg-small scripts/data/read_pg_100.json --read-tt-small scripts/data/read_tt_100.json \
  --outdir scripts/data/img/
```

Для честного сравнения прогоны делаются на пустых хранилищах. SQL-историю очищает
`TRUNCATE messages` на координаторе, Tarantool — пересоздание volume:

```bash
docker compose exec -T coordinator psql -U postgres -d social_network -c 'TRUNCATE messages;'
docker compose stop tarantool
docker compose rm -sf tarantool
docker volume rm social_tarantool_data
docker compose up -d tarantool
```

`app` зависит от healthcheck Tarantool даже при `DIALOGS_BACKEND=postgres` — стенд
единый, и это осознанно. Сырые CSV/JSON замеров генерируются в `scripts/data/`
(каталог в `.gitignore`); копия использованных в отчёте файлов лежит в
`docs/reports/data/`.

Дашборд `In-Memory dialogs` в Grafana показывает RPS и p95 по операциям и бэкенду.
Отчёт с методикой, цифрами и ограничениями:
[docs/reports/report_in_memory.md](docs/reports/report_in_memory.md).

## Совместимость со старыми инструкциями

- `docker-compose.citus.yml` — заглушка с `include: docker-compose.yml`. Команды
  `docker compose -f docker-compose.citus.yml ...` из отчётов прошлых ДЗ работают и
  поднимают тот же проект `social`; отдельного стека больше нет.
- Сервис `db` (контейнер `social_db`) — не база, а psql-клиент к `coordinator`. Он нужен,
  чтобы работали старые команды вида `docker compose exec db psql ...` и
  `docker exec social_db psql ...`. Реальная база данных — `coordinator`.
- Отчёты прошлых ДЗ не переписаны: они описывают стенд на момент выполнения, а команды
  остаются валидными через заглушку.

## Обновление с прошлых стендов

Старый Citus-стенд запускался отдельным проектом (имя проекта = имя каталога) с
контейнерами `social_citus_*`. После перехода такие контейнеры могут держать порты
5432/6379/8000/9090/3000, а команда `docker compose -f docker-compose.citus.yml down`
теперь относится к проекту `social` и их не удалит. Перед первым запуском проверьте:

```bash
docker compose ls -a
docker volume ls
```

Остановите и удалите найденные старые проекты по их фактическим именам, например:

```bash
docker compose -p <старое-имя> down -v
# или, если проект уже не описан конфигом:
docker rm -f social_citus_coordinator social_citus_worker1 social_citus_worker2 \
  social_citus_redis social_citus_app
```

`docker compose down -v` для текущего проекта удаляет **все** его volume, включая
`social_rabbitmq_data`, `social_prometheus_data` и `social_grafana_data`. Если нужно
сбросить только Citus:

```bash
docker compose down
docker volume rm social_citus_coordinator_data social_citus_worker1_data \
  social_citus_worker2_data social_citus_worker3_data
docker compose up -d --build
```

## Тестирование через Postman

1. Импортируйте файл `postman_collection.json` в Postman.
2. Выполните запрос **"1. Register User"** — он создаст анкету.
3. Выполните запрос **"2. Login"**. Скрипт в Postman сохранит полученный токен в переменные коллекции.
4. Выполните запрос **"3. Get User by ID"**, чтобы посмотреть анкету. Bearer-токен подставится в заголовки автоматически.
