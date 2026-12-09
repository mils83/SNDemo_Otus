# Социальная сеть: учебный проект (ДЗ)

Приложение — монолит на FastAPI. Данные хранит PostgreSQL под управлением Citus
(координатор и воркеры); приложение работает с ним через драйвер `psycopg2`, без ORM.

## Требования

- Docker и Docker Compose 2.20+
- Python 3.10+ — если запускаете приложение без Docker

## Запуск приложения

### Стек в Docker

Команды выполняются из корня проекта. Основной стек — Citus (координатор и два
воркера), Redis, RabbitMQ, API, чат-сервис, сервис счётчиков с отдельными
`counter-db`/`counter-redis` и relay, два узла Tarantool, воркер ленты и
WebSocket-сервис. Prometheus и Grafana подключаются профилем `monitoring`:

```bash
# без мониторинга
docker compose up -d --build

# весь стек, включая Prometheus и Grafana
docker compose --profile monitoring up -d --build
```

| Сервис | Адрес (локально) | Назначение |
| --- | --- | --- |
| app (REST API) | внутри сети `app:8000`; снаружи — через nginx `http://localhost:8080` | FastAPI, Swagger UI `/docs`; пользователи, друзья, посты, лента. Портов не публикует: при `--scale app=N` доступен только через nginx |
| nginx | http://localhost:8080 (app), http://localhost:8081 (counter) | единая точка входа: балансировка инстансов app и counter, retry, заголовок `X-Upstream` |
| haproxy | stats http://localhost:8404/stats; внутри сети `haproxy:5432` (rw) и `haproxy:5433` (ro) | единая точка входа в БД для app: запись в координатор, чтение с реплик |
| coordinator-replica-1 | внутри сети `coordinator-replica-1:5432` | потоковый стендбай координатора (только чтение) |
| coordinator-replica-2 | внутри сети `coordinator-replica-2:5432` | потоковый стендбай координатора (только чтение) |
| chat (v1 API) | http://localhost:8100 | чат-сервис, Swagger UI `/docs`; при `--scale chat=N` — порты 8100-8102 |
| counter | http://localhost:8081 (через nginx; service token) | generic-сервис счётчиков; сам host-портов не публикует |
| counter-db | внутри сети `counter-db:5432` | отдельный PostgreSQL счётчиков: `counters`, `counter_commands`; host-портов нет |
| counter-redis | внутри сети `counter-redis:6379` | кэш чтений счётчиков, без persistence; host-портов нет |
| counter-relay | внутри сети, metrics `counter-relay:9101` | доставка outbox чата в counter; host-портов нет |
| coordinator | localhost:5432 | координатор Citus; `users/friends/posts`; `messages` — baseline для `DIALOGS_BACKEND=postgres` |
| tarantool-1 | localhost:3301 | первый шард хранилища сообщений |
| tarantool-2 | localhost:3302 | второй шард хранилища сообщений |
| redis | localhost:6379 | кэш ленты |
| rabbitmq | localhost:5672, UI http://localhost:15672 | брокер (social/social) |
| ws (WebSocket) | ws://localhost:8001-8003/post/feed/posted | канал обновления ленты |
| prometheus | http://localhost:9090 | метрики Citus, RabbitMQ, API, чата, счётчиков и relay, воркера и WS |
| grafana | http://localhost:3000 (admin/admin) | дашборды «Citus cluster», «Online feed» и «Chat service» |

Внутри compose-сети чат-сервис доступен как `http://chat:8000`, counter — как
`http://counter:8000`, узлы Tarantool — как `tarantool-1:3301` и `tarantool-2:3301`.

Внешний вход в API монолита — только `http://localhost:8080` (nginx); `app` портов не
публикует. Внутри контейнера `app` приложение по-прежнему слушает
`localhost:8000` (это сам app), поэтому `docker compose exec app ...`, тесты и
скрипты, запускаемые внутри контейнера, используют 8000. Адрес
`http://localhost:8000` в примерах прошлых разделов — исторический (когда app
публиковал порт); снаружи вместо него используйте `http://localhost:8080`.
API сервиса счётчиков публикуется отдельным listener-ом nginx `:8081` — см. раздел
«ДЗ „Сервис счётчиков“».

`monitoring/prometheus.yml` смонтирован файлом. Если конфиг менялся, одного
`docker compose up -d` недостаточно: контейнер сохраняет старый inode и продолжает
работать со старым конфигом. После синхронизации пересоздайте Prometheus:

```bash
docker compose --profile monitoring up -d --force-recreate prometheus
```

Третий воркер для демонстрации решардинга поднимается профилем `scale`:

```bash
docker compose --profile scale --profile monitoring up -d
```

Свежий volume инициализируется `init.sql` и `scripts/dialog_schema.sql` автоматически.
Стек работает на PostgreSQL 17 (образ Citus 14.2). Для чистой инициализации Citus
удалите только его volume (см. [раздел «Обновление с прошлых стендов»](#обновление-с-прошлых-стендов)).

### Обновление с прошлых стендов

Стек прошлой версии запускал одиночный сервис `tarantool` (контейнер
`social_tarantool`, порт 3301). В новом compose порт 3301 публикует `tarantool-1`,
поэтому оставшийся orphan-контейнер займёт порт и `up` упадёт с
`Bind for 0.0.0.0:3301 failed`. Перед обновлением остановите и удалите контейнеры
прошлого стека:

```bash
docker compose down --remove-orphans
docker compose up -d --build --remove-orphans
```

Если удалять весь стек не хочется, достаточно убрать старый контейнер:
`docker rm -f social_tarantool`.

Данные одиночного узла в шардированный стек не мигрируются: старый volume
`social_tarantool_data` можно удалить (`docker volume rm social_tarantool_data`),
новые узлы создадут `social_tarantool_data_1`/`social_tarantool_data_2` с пустыми space'ами.

При синхронизации файлов по scp на хосте может остаться старый дашборд
`monitoring/grafana/dashboards/in-memory.json` (в репозитории он переименован в
`chat-service.json`). Удалите или переименуйте его на хосте, иначе Grafana
подхватит устаревший дашборд.

После изменения `monitoring/prometheus.yml` пересоздайте Prometheus — контейнер
держит старый inode файла:

```bash
docker compose --profile monitoring up -d --force-recreate prometheus
```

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

Эндпоинты (Bearer JWT, Swagger UI: `http://localhost:8080/docs`):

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

## ДЗ «Масштабируемая подсистема диалогов» (Шардирование)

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

Эндпоинты (Bearer JWT; Swagger UI: `http://localhost:8080/docs`):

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

Скрипты запускаются внутри контейнера `app`; их дефолты рассчитаны на это
окружение: `API_URL=http://localhost:8000` — сам app, `WS_URL=ws://ws:8000/post/feed/posted` —
сервис `ws` в compose-сети. При запуске вне Docker задайте адреса явно:
`API_URL=http://localhost:8000` и `WS_URL=ws://localhost:8001/post/feed/posted`.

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

Модуль диалогов перенесён в Tarantool: сообщения лежат в memtx-space `messages` с WAL, а
вся логика диалога — в Lua: канонический ключ пары, запрет отправки самому себе, порядок
и выборка. Процедуры: `dialog_send`, `dialog_list`, `dialog_import`, `dialog_count`,
`dialog_has`. Python вызывает только их через коннектор, прямых запросов в space'ы нет.
Узлы Tarantool (`tarantool-1` :3301, `tarantool-2` :3302) входят в общий стек; сервис
`chat` стартует только после их healthcheck.

По умолчанию диалоги работают через Tarantool. Для сравнения оставлен прежний SQL-путь к
Citus — переменная `DIALOGS_BACKEND` теперь у сервиса `chat` (команды ниже). Прямых
обращений к Tarantool из `app` больше нет: старый API `/dialog/*` проксирует в `chat`.

Проверки:

```bash
# сценарии API: обе стороны диалога, пустой диалог, 400/404, пустой текст
docker compose exec app python scripts/verify_dialogs.py

# сохранность после рестарта: seed -> restart Tarantool -> check
docker compose exec app python scripts/verify_dialogs.py --phase seed
docker compose restart tarantool-1 tarantool-2
docker compose exec app python scripts/verify_dialogs.py --phase check

# 503 при остановленном хранилище
docker compose stop tarantool-1 tarantool-2
docker compose exec app python scripts/verify_dialogs.py --expect-503
docker compose start tarantool-1 tarantool-2

# TAP-тесты Lua: 25 проверок на каждом узле. unset TT_* обязателен — иначе
# образ уходит в режим cluster-config; hostname показывает узел.
docker compose exec -T tarantool-1 sh -c "unset TT_APP_NAME TT_INSTANCE_NAME; hostname; tarantool /opt/tarantool/dialog_test.lua"
docker compose exec -T tarantool-2 sh -c "unset TT_APP_NAME TT_INSTANCE_NAME; hostname; tarantool /opt/tarantool/dialog_test.lua"
```

Перенос истории из Citus (идемпотентен по id; требует пустого target — см. ниже) выполняется в контейнере `chat`:

```bash
docker compose exec chat python scripts/migrate_dialogs.py
```

Запускать миграцию нужно до первого v1-трафика: скрипт проверяет, что все
target-узлы пусты, и при непустом хранилище отказывается работать (exit code 1).
После появления сообщений в чате id, выданные узлами, могут пересечься с
импортируемыми из Citus в том же диалоге; осознанный повторный запуск возможен
только с флагом `--allow-nonempty` (строки заменяются по id).

Замеры «до/после»: сначала baseline на Citus, затем Tarantool. Для честного сравнения
хранилища должны быть пустыми (очистка — ниже).

```bash
# baseline: SQL/Citus (бэкенд переключается у сервиса chat)
DIALOGS_BACKEND=postgres docker compose up -d chat
docker compose exec app python scripts/dialog_load.py --seconds 120 --pairs 4 --out scripts/data/load_pg.csv
docker compose exec app python scripts/dialog_read_bench.py --messages 1000 --seconds 30 --threads 4 --out scripts/data/read_pg.json
docker compose exec app python scripts/dialog_read_bench.py --messages 100 --seconds 20 --threads 4 --out scripts/data/read_pg_100.json

# Tarantool (по умолчанию)
docker compose up -d chat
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

Очистка перед прогоном: SQL-историю убирает `TRUNCATE messages` на координаторе,
Tarantool — пересоздание volume.

```bash
docker compose exec -T coordinator psql -U postgres -d social_network -c 'TRUNCATE messages;'
docker compose stop tarantool-1 tarantool-2
docker compose rm -sf tarantool-1 tarantool-2
docker volume rm social_tarantool_data_1 social_tarantool_data_2
docker compose up -d tarantool-1 tarantool-2
```

`chat` зависит от healthcheck обоих узлов Tarantool даже при
`DIALOGS_BACKEND=postgres` — так устроен единый стенд. Сырые CSV/JSON замеров
генерируются в `scripts/data/` (каталог в `.gitignore`); копия использованных в отчёте
файлов лежит в `docs/reports/data/`.

Дашборд `Chat service` в Grafana показывает RPS, p95 и ошибки по операциям и бэкенду.
Методика, цифры и ограничения — в
[отчёте](docs/reports/report_in_memory.md).

## ДЗ «Разделение монолита на сервисы»

Домен диалогов вынесен из монолита в отдельный сервис `chat` (FastAPI). Монолит
остаётся владельцем пользователей, друзей, постов и ленты, а его старые эндпоинты
`/dialog/*` работают как раньше и проксируют запросы в чат-сервис. Новые клиенты ходят
напрямую в версионированный API v1; монолит в их запросах не участвует. Сообщения
хранятся в двух узлах Tarantool: диалог целиком живёт на одном узле, узел выбирается
по `md5(dialog_id) % 2`.

| Сервис | Адрес (локально) | Назначение |
| --- | --- | --- |
| app | http://localhost:8080 (через nginx); внутри сети `app:8000` | монолит: users/friends/posts/feed; старый API `/dialog/*` — фасад |
| chat | http://localhost:8100 | чат-сервис, v1 API; Swagger UI `/docs` |
| tarantool-1 | localhost:3301 | первый шард хранилища сообщений |
| tarantool-2 | localhost:3302 | второй шард хранилища сообщений |

Внутри compose: `http://chat:8000`, `tarantool-1:3301`, `tarantool-2:3301`.

Запуск — как у основного стека:

```bash
docker compose up -d --build
# вместе с Prometheus и Grafana
docker compose --profile monitoring up -d --build
```

### API v1

Авторизация — `Authorization: Bearer <jwt>` от `/login` монолита: чат-сервис проверяет
тот же токен общим секретом `JWT_SECRET`. `user_id` в пути — собеседник; текущий
пользователь берётся из claim `uid`.

| Метод | Путь | Назначение |
| --- | --- | --- |
| POST | `/v1/dialogs/{user_id}/messages` | отправить `{"text": "..."}`; 201 — `{"id", "created_at"}` |
| GET | `/v1/dialogs/{user_id}/messages?limit=50&before_id=<id>` | страница диалога от новых к старым |

`limit` — 1..200, по умолчанию 50; `before_id` — строго меньший `id`; ответ —
`{"messages": [{"id", "from", "to", "text", "created_at"}], "has_more": bool}`.
Коды: 400 — себе, 401 — нет/битый токен, 404 — получатель не найден, 503 — хранилище
недоступно. `id` уникален в пределах диалога (ключ — `(dialog_id, id)`), курсор всегда
используется в URL конкретного диалога.

```bash
# 1. Регистрация и логин — в монолите: пользователями владеет app
curl -s -X POST http://localhost:8080/user/register \
  -H 'Content-Type: application/json' \
  -d '{"username":"alice","password":"testpass123","first_name":"Alice","last_name":"Chat","birth_date":"1990-01-01","gender":"female"}'

TOKEN=$(curl -s -X POST http://localhost:8080/login \
  -d 'username=alice&password=testpass123' | python -c \
  "import sys, json; print(json.load(sys.stdin)['access_token'])")

# 2. Отправка напрямую в чат-сервис; зарегистрируйте второго пользователя
# и подставьте его id вместо 2
curl -s -X POST http://localhost:8100/v1/dialogs/2/messages \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"text": "привет"}'
# {"id": 1, "created_at": 1765220000.0}

# 3. Страница диалога; следующая — с before_id последнего (самого старого) id
curl -s "http://localhost:8100/v1/dialogs/2/messages?limit=50" \
  -H "Authorization: Bearer $TOKEN"
curl -s "http://localhost:8100/v1/dialogs/2/messages?limit=50&before_id=100" \
  -H "Authorization: Bearer $TOKEN"
```

### X-Request-Id

Оба сервиса читают входящий `X-Request-Id` (или генерируют UUID), возвращают его в
ответе и пишут в лог. Фасад передаёт тот же id в чат-сервис, поэтому в логах `app` и
`chat` — одна цепочка:

```bash
curl -si -H "Authorization: Bearer $TOKEN" -H 'X-Request-Id: demo-12345' \
  http://localhost:8080/dialog/2/list | grep -i x-request-id
docker compose logs --no-log-prefix app chat | grep demo-12345
```

Обе строки лога будут содержать `request_id=demo-12345` (пути `/dialog/2/list` и
`/v1/dialogs/2/messages`). Без входящего заголовка id генерируется и тоже возвращается
в `X-Request-Id` ответа.

### Старый API не изменился

| Вызов | Ответ |
| --- | --- |
| `POST /dialog/{user_id}/send` | 200 `{"message": "Сообщение отправлено"}`; 400 — себе, 404 — нет получателя, 401/503 — как раньше |
| `GET /dialog/{user_id}/list` | массив `{"from", "to", "text"}` хронологически; пустой диалог — `[]` |

Фасад сам листает v1 страницами по 200 сообщений, реверсит порядок и убирает
`id`/`created_at`, поэтому старый клиент не видит разницы. Сообщение, отправленное
старым API, видно в v1, и наоборот.

### Проверки

```bash
# весь набор (tarantool-бэкенд): 85 тестов
docker compose exec -T app python -m pytest tests/ -v

# сквозные сценарии: v1, пагинация, совместимость, X-Request-Id, шардирование
docker compose exec -T app python scripts/verify_chat.py

# TAP Lua: 25 проверок на каждом узле; unset TT_* обязателен для образа
docker compose exec -T tarantool-1 sh -c "unset TT_APP_NAME TT_INSTANCE_NAME; hostname; tarantool /opt/tarantool/dialog_test.lua"
docker compose exec -T tarantool-2 sh -c "unset TT_APP_NAME TT_INSTANCE_NAME; hostname; tarantool /opt/tarantool/dialog_test.lua"

# 503 при остановленных узлах
docker compose stop tarantool-1 tarantool-2
docker compose exec -T app python scripts/verify_chat.py --expect-503
docker compose start tarantool-1 tarantool-2
```

Проверка на прежнем SQL-бэкенде (7 тестов) и возврат:

```bash
DIALOGS_BACKEND=postgres docker compose up -d chat
docker compose exec -T app python -m pytest tests/test_sharding.py tests/test_dialog_api.py -v
docker compose up -d chat
```

### Масштабирование и нагрузка

`chat` не хранит состояние: JWT проверяется локально, маршрут диалога вычисляется из
`dialog_id`, поэтому реплики равноправны. Нагрузка — `scripts/chat_load.py` (send+list
через v1, per-second CSV), запускается из контейнера `app` на внутренние имена реплик:

```bash
docker compose up -d --scale chat=2
docker compose exec -T app python scripts/chat_load.py --seconds 30 --pairs 4 \
  --base-url http://social-chat-1:8000 --out scripts/data/chat_1.csv
docker compose exec -T app python scripts/chat_load.py --seconds 30 --pairs 4 \
  --base-url http://social-chat-2:8000 --out scripts/data/chat_2.csv
docker compose up -d --scale chat=1
```

CSV-колонки те же, что у `dialog_load.py`, — графики строятся теми же скриптами.
Prometheus подхватывает реплики через DNS-дискавери job `chat`; дашборд Grafana —
«Chat service».

В стенде чат-сервис читает `users` из Citus лабораторными кредами `postgres/postgres`;
для продакшена нужна отдельная read-only роль или сервис пользователей. Миграция
истории из Citus (`migrate_dialogs.py`) должна выполняться до первого v1-трафика — см.
раздел «Применение In-Memory СУБД».

Методика, таблицы замеров, распределение по шардам и оговорки — в
[отчёте](docs/reports/report_services.md).

## ДЗ «Отказоустойчивость приложений» (HAProxy + Nginx)

У координатора Citus появились два потоковых стендбая `coordinator-replica-1/2`,
перед ними стоит HAProxy, а монолит `app` масштабируется и работает за Nginx.
Под нагрузкой убиваются реплика координатора и один инстанс приложения: клиент
с повторами продолжает получать ответы, HAProxy и Nginx логируют переключения,
репликация догоняет записанное. Конфиги, логи и цифры — в
[отчёте](docs/reports/report_fault_tolerance.md).

### Сервисы

| Сервис | Адрес | Роль |
| --- | --- | --- |
| nginx | http://localhost:8080 | единая точка входа в API: round-robin по инстансам `app`, retry, `X-Upstream` |
| app | `app:8000` внутри сети, портов наружу нет | монолит; при `--scale app=N` доступен только через nginx |
| haproxy | stats http://localhost:8404/stats; внутри сети `haproxy:5432` (rw) и `haproxy:5433` (ro) | единая точка входа в БД: запись в координатор, чтение с реплик |
| coordinator-replica-1/2 | внутри сети `coordinator-replica-1/2:5432` | потоковые стендбаи координатора, только чтение |
| coordinator | localhost:5432 | мастер Citus; в него пишет HAProxy `:5432` |

### Запуск

На свежем volume, по ожиданию, достаточно одной команды (clean-volume setup
отдельно не проверялся — проверен только существующий volume):

```bash
docker compose up -d --build --remove-orphans
```

Если volume координатора уже существовал до этого ДЗ, init-скрипты на нём не
выполняются: роль `replicator` и правило `pg_hba` нужно добавить разово, двумя
командами **до** полного запуска стека (иначе реплики не смогут сделать
`pg_basebackup`). На свежем volume это должен делать
`scripts/coordinator_replication.sql` автоматически (ожидание: clean-volume
setup не проверялся), и тогда порядок не важен.

```bash
# существующий volume: разовый setup репликации (выполняется один раз)
docker compose up -d coordinator
docker compose exec -T coordinator psql -U postgres -d social_network \
  -c "CREATE ROLE replicator WITH LOGIN REPLICATION PASSWORD 'replicator';"
docker compose exec -T coordinator sh -c \
  'echo "host replication replicator 0.0.0.0/0 trust" >> /var/lib/postgresql/data/pg_hba.conf && psql -U postgres -d social_network -c "SELECT pg_reload_conf();"'

# после setup (или сразу на свежем volume); --remove-orphans — при
# обновлении существующего стенда, чтобы убрать контейнеры прошлой версии
docker compose up -d --build --remove-orphans
```

Три инстанса приложения:

```bash
docker compose up -d --scale app=3 app
```

`app` не публикует порты, поэтому масштабирование не конфликтует за `8000`;
Nginx видит новые инстансы через `resolver 127.0.0.11` и `server app:8000 resolve`
— рестарт Nginx не нужен.

Бюджет соединений с БД: у `app` выставлен `DB_POOL_MAX=8` на пул (мастер и
реплики — два пула). Три инстанса дают 2 × 8 × 3 = 48 соединений, вместе с
chat/worker — около 88 при `max_connections=100`. Без лимита дефолт 20 на пул
даёт 120 только от `app` и переполняет PostgreSQL.

### Проверки

```bash
# обе реплики в streaming/async
docker compose exec -T coordinator psql -U postgres -d social_network \
  -c "SELECT application_name, state, sync_state FROM pg_stat_replication;"

# реплика в recovery и читает локальную таблицу users
docker compose exec -T coordinator-replica-1 psql -U postgres -d social_network \
  -c "SELECT pg_is_in_recovery(), (SELECT count(*) FROM users) AS users;"

# HAProxy: pg_master/coordinator и обе реплики UP, coordinator в pg_replicas — backup
curl -s http://localhost:8404/stats

# Nginx: заголовок X-Upstream показывает фактический инстанс; при scale — три адреса
for i in $(seq 1 6); do
  curl -sD - -o /dev/null http://localhost:8080/docs | grep -i '^x-upstream'
done
```

`docker compose exec app ...` при `--scale app=3` требует выбрать контейнер:
Compose отвечает ошибкой, если у сервиса несколько реплик. Используйте
`--index`:

```bash
# один инстанс (штатный режим)
docker compose exec -T app python -m pytest tests/ -v

# три инстанса: выбрать первый
docker compose exec -T --index 1 app python -m pytest tests/ -v
```

### Эксперимент

Нагрузка идёт через Nginx; за 90 секунд 8 потоков шлют смесь `GET /user/get`,
`GET /user/search`, `POST /perf/write` и каждый ~50-й запрос — `POST /login`
одной из подготовленных учёток (form-data). Клиент повторяет GET, `/login` и
диагностическую запись `/perf/write` до `--retries` раз; при подготовке учёток
повторяется и `POST /user/register`, а ответ 400 «already registered»
считается успехом — запись уже прошла.
`errors_raw` — сбои до повторов, `errors` — после (exit code 0 только при
`errors == 0`). Повтор `/perf/write` — at-least-once, дубли строк `write_test`
допустимы.

```bash
# терминал 1: нагрузка (one-off контейнер, портов не публикует)
docker compose run -d --rm --name ft-load -e PYTHONUNBUFFERED=1 app \
  python scripts/ft_load.py --base-url http://nginx --seconds 90 \
  --threads 8 --retries 5 --out scripts/data/ft_run.csv
docker logs -f ft-load

# терминал 2: аварии по таймлайну T+15 / T+30 / T+45 / T+60
docker kill -s KILL social_coord_replica1   # T+15: реплика
docker compose start coordinator-replica-1  # T+30: вернуть реплику
docker kill -s KILL social-app-2            # T+45: инстанс app
docker compose up -d --scale app=3 app      # T+60: вернуть третий инстанс
```

`docker kill -s KILL` — это тот же SIGKILL, но доставленный Docker снаружи:
`kill -9 1` изнутри контейнера не работает, потому что SIGKILL для PID 1 в его
PID-namespace игнорируется.

Логи переключений и итоги:

```bash
# HAProxy пишет событие дважды: raw-строкой и через WARNING (syslog)
docker compose logs haproxy | grep -E 'is (DOWN|UP)'
# только композитные строки (внутренние ретраи Nginx), не все запросы
docker compose logs nginx | grep -E 'ust=[0-9]+, '
docker compose exec -T coordinator psql -U postgres -d social_network \
  -c "SELECT count(*), max(id) FROM write_test;"
```

Вернуть штатный масштаб: `docker compose up -d --scale app=1 app`.

Лабораторные упрощения: HAProxy 2.9 уже EOL (в проде — LTS-ветка), stats
`:8404` открыт без авторизации, а `X-Upstream` раскрывает внутренние адреса
инстансов. В проде stats закрывают auth/сетью, заголовок убирают.

## ДЗ «Сервис счётчиков»

Сервис `counter` — отдельный generic-сервис целочисленных счётчиков. Он не знает
домена: счётчик — это пара `(namespace, key)` и значение, а смысл ключей задают
производители (чат — `unread:{user}:{dialog}`, `unread:{user}:total`, монолит —
`posts:{user}`). Консистентность с источниками истины обеспечивает оркестрированная
SAGA: чат пишет сообщение и событие в Tarantool одной локальной транзакцией,
`counter-relay` доставляет событие в counter, а `reconcile_counters.py` чинит
расхождения. Подробности и замеры — в [отчёте](docs/reports/report_counters.md).

Сервис `counter` сам host-портов не публикует: снаружи он доступен только через Nginx
`http://localhost:8081` с заголовком `X-Service-Token`. `counter-db` и
`counter-redis` тоже не публикуют портов, а `counter-relay` отдаёт только метрики
`:9101` внутри compose-сети.

| Сервис | Адрес (локально) | Назначение |
| --- | --- | --- |
| counter | http://localhost:8081 (через nginx) | API счётчиков; нужен `X-Service-Token` |
| counter-db | без host-портов, `counter-db:5432` внутри сети | PostgreSQL `counters` + журнал `counter_commands`; креды `counter/counter` |
| counter-redis | без host-портов, `counter-redis:6379` внутри сети | кэш чтений, без persistence |
| counter-relay | без host-портов, metrics `counter-relay:9101` | доставка `counter_outbox` из Tarantool в counter |

Запуск — как у основного стека:

```bash
docker compose up -d --build
docker compose ps
```

`nginx`, `chat`, `counter-relay` и Prometheus не зависят от `counter`: при
остановленных `counter-db`/`counter-redis` команда
`docker compose up -d app chat nginx` поднимает социальную часть, и `:8080`
отвечает. `counter` при этом стартует отдельно: `counter-db` должен быть healthy,
`counter-redis` — только запущен (кэш опционален, чтения уйдут в PostgreSQL).

Сквозная проверка (7 сценариев: send→unread→read, идемпотентность, регистр,
batch/листинг/401, posts ±1, reconciliation, health через Nginx):

```bash
docker compose exec -T app python scripts/verify_counters.py

# полный набор тестов (DB-тесты counter требуют контейнера counter:
# локально tests/test_counter_store_db.py пропускается без COUNTER_DB_HOST)
docker compose exec -T app python -m pytest tests/ -v
```

### API

Все `/v1`-запросы требуют service token, `/healthz` и `/metrics` открыты. Внутри
контейнера `app` сервис доступен как `http://counter:8000`, но для пользователя
примеры ниже идут через Nginx на `localhost:8081`.

```bash
TOKEN=counter-internal-token

curl -s http://localhost:8081/healthz
# {"status":"ok"}

curl -s -H "X-Service-Token: $TOKEN" \
  http://localhost:8081/v1/counters/demo/user42
# отсутствующий счётчик: {"namespace":"demo","key":"user42","value":0,"version":0,"exists":false}

# batch apply: все операции одной команды атомарны
curl -s -X POST http://localhost:8081/v1/counters/apply \
  -H "X-Service-Token: $TOKEN" -H 'Content-Type: application/json' \
  -d '{"idempotency_key":"demo-apply-1","operations":[{"namespace":"demo","key":"User42","delta":1}]}'
# {"results":[{"namespace":"demo","key":"user42","value":1,"version":1,"exists":true}]}

# повтор с тем же idempotency_key значение не удваивает
curl -s -X POST http://localhost:8081/v1/counters/apply \
  -H "X-Service-Token: $TOKEN" -H 'Content-Type: application/json' \
  -d '{"idempotency_key":"demo-apply-1","operations":[{"namespace":"demo","key":"User42","delta":1}]}'

# чтение одного, batch и листинг по prefix
curl -s -H "X-Service-Token: $TOKEN" \
  http://localhost:8081/v1/counters/demo/USER42
curl -s -H "X-Service-Token: $TOKEN" \
  "http://localhost:8081/v1/counters?namespace=demo&keys=user42,missing"
curl -s -H "X-Service-Token: $TOKEN" \
  "http://localhost:8081/v1/counters?namespace=demo&prefix=user"

# increment — обёртка над apply для одного ключа
curl -s -X POST http://localhost:8081/v1/counters/demo/user42/increment \
  -H "X-Service-Token: $TOKEN" -H 'Content-Type: application/json' \
  -d '{"delta":1,"idempotency_key":"demo-inc-1"}'
```

Ключи счётчиков регистронезависимы: `User42`, `user42` и `USER42` — один счётчик,
в ответе всегда канонический `user42`. `namespace` — только нижний регистр.
Отсутствующий ключ возвращается с `value=0` и `exists=false`; `409` — конфликт
идемпотентности/`expected_version`, `422` — невалидные параметры, `503` —
недоступна `counter-db`.

### Чат: send → unread → read → total

Понадобятся два пользователя. `A_ID`/`B_ID` — id из ответа `/user/register`,
`TOKEN_A`/`TOKEN_B` — `access_token` из `/login` (см. раздел «API v1» выше).
Сообщения идут через чат на `localhost:8100`, счётчики обновляет relay.

```bash
# A отправляет B три сообщения
for i in 1 2 3; do
  curl -s -X POST http://localhost:8100/v1/dialogs/$B_ID/messages \
    -H "Authorization: Bearer $TOKEN_A" -H 'Content-Type: application/json' \
    -d "{\"text\":\"counter-$i\"}"
done
sleep 1  # relay доставляет outbox асинхронно

# B: непрочитанные в диалоге с A и суммарно
curl -s http://localhost:8100/v1/dialogs/$A_ID/unread \
  -H "Authorization: Bearer $TOKEN_B"
# {"unread":3,"source":"counter"}
curl -s http://localhost:8100/v1/users/me/unread \
  -H "Authorization: Bearer $TOKEN_B"
# {"unread":3,"source":"counter"}

# B отмечает диалог прочитанным; декременты уедут через outbox/relay
curl -s -X POST http://localhost:8100/v1/dialogs/$A_ID/read \
  -H "Authorization: Bearer $TOKEN_B"
# {"last_read_id":...,"marked":3,"outbox_id":...}

sleep 1
curl -s http://localhost:8100/v1/dialogs/$A_ID/unread \
  -H "Authorization: Bearer $TOKEN_B"
# {"unread":0,"source":"counter"}
```

Если counter недоступен, `unread`/`total` считаются фактически по Tarantool и
возвращают `"source":"actual"`; после старта counter и relay значения сходятся
обратно на `"source":"counter"`. Повторный `read` того же диапазона даёт
`marked=0` и не уменьшает счётчик дважды.

### Нагрузка

Скрипт запускается внутри контейнера `app`, где доступны `http://nginx:8081`,
`http://counter:8000` и `http://chat:8000`. Профиль по умолчанию — 90% batch-чтений
и 10% apply, 16 потоков, 90 секунд:

```bash
docker compose exec app python scripts/counter_load.py \
  --base-url http://nginx:8081 --seconds 90 --threads 16 \
  --out scripts/data/counter_load.csv
```

Рядом с CSV пишется `<stem>.summary.json` (для `counter_load.csv` это
`counter_load.summary.json`: RPS, p50/p95, errors, cache hit ratio,
распределение `X-Upstream`). Exit code 0 только при `errors == 0`; при
`worker_failures > 0` или нулевом числе запросов скрипт завершается с ошибкой.

### Сверка и отображение

```bash
# счётчики пользователя: unread total, каждый диалог, posts
docker compose exec app python scripts/show_counters.py --user-id 5

# сверка unread: по умолчанию ждёт опустошения counter_outbox (до 30 с)
docker compose exec app python scripts/reconcile_counters.py \
  --namespace unread --user-id 5

# починка расхождений через PUT с expected_version
docker compose exec app python scripts/reconcile_counters.py \
  --namespace unread --user-id 5 --fix

# посты: сравнение с COUNT(*) из Citus, --all — все авторы
docker compose exec app python scripts/reconcile_counters.py \
  --namespace posts --all --fix
```

Без `--fix` скрипт печатает `checked/drifted/fixed/remaining` и завершается с кодом
1, если drift остался. Для unread перед сверкой нужно раздренировать outbox
(скрипт делает это сам; с `--fix` проверяет outbox повторно и пересобирает снимок;
`--no-wait` — только аварийный ручной режим). Это не freeze: сверку запускают при
низком трафике. Для posts выдерживается пауза `--settle-seconds`, чтобы не
перезаписать значение, пока best-effort вызов ещё летит; в режиме `--all`
существующие `posts:*` из листинга counter (до 1000 ключей) сверяются даже при
нулевом `COUNT(*)`, чтобы «зависший» счётчик автора без постов получил 0.
Counter читается с `fresh=1` в обход кэша; при 409 версия берётся из
`detail.current` ответа, иначе — свежим чтением.

### Chaos-сценарии

```bash
# TOKEN и B_ID — из разделов «API» и «Чат»; при новой сессии задайте их снова.
TOKEN=counter-internal-token

# 1. Три реплики counter; во время нагрузки (30 с) убить одну реплику.
#    Nginx повторит запрос на живую, errors останутся нулевыми.
docker compose up -d --scale counter=3 counter
docker compose exec app python scripts/counter_load.py \
  --base-url http://nginx:8081 --seconds 30 --threads 16 \
  --out scripts/data/chaos1.csv
# в другом терминале через ~8 с после старта нагрузки:
docker kill -s KILL social-counter-1
docker compose up -d --scale counter=1 counter

# 2. Redis down: чтения уходят в PostgreSQL, недоступность кэша не даёт 503.
docker compose stop counter-redis
docker compose exec app python scripts/counter_load.py \
  --base-url http://nginx:8081 --seconds 30 --threads 16 \
  --out scripts/data/chaos2.csv
docker compose start counter-redis

# 3. counter и relay остановлены: сообщения копятся в outbox и Tarantool.
docker compose stop counter counter-relay
# отправьте 5 сообщений командами из раздела «Чат»: unread/total вернут
# source=actual, counter_outbox pending=5
docker compose start counter counter-relay
# после доставки: unread/total -> source=counter, pending=0

# 4. Порча счётчика и починка сверкой.
curl -s -X PUT http://localhost:8081/v1/counters/unread/$B_ID:total \
  -H "X-Service-Token: $TOKEN" -H 'Content-Type: application/json' \
  -d '{"value":4242,"idempotency_key":"chaos4-corrupt-1"}'
docker compose exec app python scripts/reconcile_counters.py \
  --namespace unread --user-id $B_ID          # drift, exit 1
docker compose exec app python scripts/reconcile_counters.py \
  --namespace unread --user-id $B_ID --fix    # remaining=0
```

### Ограничения и лабораторные упрощения

- Гарантия — eventual consistency: счётчик может отставать на время retry relay
  или до запуска сверки; при гонке read/send возможен временный отрицательный
  unread, UI показывает `max(0, value)`.
- `counter-relay` — один экземпляр; несколько требуют партиционирования outbox или
  лизов.
- История сообщений при внедрении считается прочитанной (`read_state` стартует с
  максимума id в диалоге) — это правило стенда, а не продуктовое требование.
- Posts обновляются best-effort: при сбое counter между коммитом поста и вызовом
  расхождение чинится только сверкой.
- `counter_commands` (журнал идемпотентности) не чистится; в production нужны
  retention/партиционирование.
- Auth лабораторный: статический `X-Service-Token` (`counter-internal-token`) и
  креды `counter/counter`; в production нужны секреты, mTLS и network policy.
- `counter-redis` без persistence: потеря кэша не теряет данные, только прогревает
  его заново. При кратковременном сбое Redis чтение может отдать stale-значение до
  TTL (300 с) или удаления dirty-ключей; сверка обходит кэш через `fresh=1`.
- `counter_outbox` не чистится: строки `sent`/`failed` накапливаются, в production
  нужны retention/архивирование и разбор DLQ.
- Cache-метрики при `--scale counter>1` приблизительны: `/metrics` через Nginx
  читает случайную реплику.
- После `docker kill` возможен короткий 502, пока Nginx обновляет resolver;
  клиентский retry его поглощает.
- При исчерпании пула `counter-db` запрос ждёт соединение до 5 секунд, поэтому
  p95 растёт; при длительной перегрузке возможен 503 по deadline. На соединениях
  пула заданы `connect_timeout=2` (`COUNTER_DB_CONNECT_TIMEOUT`) и
  `statement_timeout=5000` мс (`COUNTER_DB_STATEMENT_TIMEOUT_MS`).
- При `DIALOGS_BACKEND=postgres` новые read/unread-эндпоинты чата отвечают 501.

## Тестирование через Postman

1. Импортируйте файл `postman_collection.json` в Postman.
2. Выполните запрос **"1. Register User"** — он создаст анкету.
3. Выполните запрос **"2. Login"**. Скрипт в Postman сохранит полученный токен в переменные коллекции.
4. Выполните запрос **"3. Get User by ID"**, чтобы посмотреть анкету. Bearer-токен подставится в заголовки автоматически.
