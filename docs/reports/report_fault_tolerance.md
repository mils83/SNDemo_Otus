# Отчёт по ДЗ «Отказоустойчивость приложений»

Монолит FastAPI работает за Nginx в трёх инстансах, а его база — за HAProxy:
запись идёт в координатор Citus, чтение — в две потоковые реплики координатора.
Во время нагрузки убиваются реплика и один инстанс приложения: клиент продолжает
получать ответы, HAProxy и Nginx пишут переходы в логи, репликация догоняет
записанное. Ниже — топология, конфигурации, условия и результаты финального
прогона 2026-12-09 (90 секунд, 8 потоков, 68 810 запросов).

## 1. Цель и топология

Цель — показать, что отказ отдельного узла не превращается в отказ сервиса:

- падение реплики координатора не роняет чтение: HAProxy уводит трафик на вторую
  реплику, а при отказе обеих — на координатор как `backup`;
- падение инстанса `app` не роняет API: Nginx перекидывает запросы на живые
  инстансы;
- приложение само выбрасывает мёртвые соединения из пула, а не раздаёт их
  бесконечно после `kill -9` узла БД;
- потоковая репликация догоняет записи, сделанные во время аварии.

```text
клиент
  │  HTTP :8080
  ▼
nginx:8080 ──── round-robin ────► app-1 / app-2 / app-3   (app:8000, портов наружу нет)
                                       │
                     запись            │            чтение
                        ▼              │               ▼
                 haproxy:5432 ─────────┴────────► haproxy:5433
                        │                               │
                        ▼                               ├──► coordinator-replica-1 (ro)
                  coordinator (rw)                      ├──► coordinator-replica-2 (ro)
                                                        └──► coordinator (backup, ro)

chat ──► tarantool-1/2, coordinator;  worker/ws/redis/rabbitmq — без изменений
```

Ключевые решения:

- `app` **не публикует порты**: единственный внешний вход в API — Nginx на
  `localhost:8080`. Внутри compose-сети приложение доступно как `app:8000`;
  Nginx балансирует все инстансы, поднятые через `--scale app=N`.
- HAProxy — единая точка входа в БД для `app`: `haproxy:5432` (запись) и
  `haproxy:5433` (чтение). Приложение не ходит в координатор или реплики напрямую.
- `coordinator-replica-1/2` — потоковые стендбаи координатора (тот же образ
  `citusdata/citus:14.2.0-pg17`), данные — в named volumes.
- `chat`, `worker` и `ws` по-прежнему ходят в `coordinator:5432` напрямую: их
  отказоустойчивость вне рамок задания.

## 2. Как устроено

### 2.1. Реплики координатора

| Сервис | Контейнер | Volume | Роль |
| --- | --- | --- | --- |
| `coordinator-replica-1` | `social_coord_replica1` | `coordinator_replica1_data` | стендбай, `application_name=coord_replica_a` |
| `coordinator-replica-2` | `social_coord_replica2` | `coordinator_replica2_data` | стендбай, `application_name=coord_replica_b` |

Обе реплики используют образ `citusdata/citus:14.2.0-pg17`, healthcheck
`pg_isready` и один и тот же bootstrap-скрипт
`fault-tolerance/replica/bootstrap.sh`:

```bash
#!/bin/bash
set -e
if [ ! -s "$PGDATA/PG_VERSION" ]; then
  until pg_isready -h "$MASTER_HOST" -U postgres -q; do sleep 1; done
  pg_basebackup -R -X stream -P -v -U replicator -D "$PGDATA" -h "$MASTER_HOST"
  sed -i "s|primary_conninfo = .*|primary_conninfo = 'host=$MASTER_HOST user=replicator application_name=$APPLICATION_NAME password=replicator'|" "$PGDATA/postgresql.auto.conf"
fi
exec /usr/local/bin/docker-entrypoint.sh postgres
```

При пустом `PGDATA` контейнер ждёт координатор, делает `pg_basebackup` и
прописывает `application_name`; при непустом — просто стартует, поэтому реплика
переживает рестарт контейнера.

**Setup репликации.** На свежем volume роль `replicator` и правило `pg_hba`
создаёт init-скрипт `scripts/coordinator_replication.sql`, смонтированный третьим
в `/docker-entrypoint-initdb.d/`:

```sql
CREATE ROLE replicator WITH LOGIN REPLICATION PASSWORD 'replicator';

\! echo 'host    replication     replicator      0.0.0.0/0               trust' >> "${PGDATA}/pg_hba.conf"
```

На **существующем** volume init-скрипты не выполняются, поэтому разово
применяются две команды (роль, строка `pg_hba`, reload):

```bash
docker compose exec -T coordinator psql -U postgres -d social_network \
  -c "CREATE ROLE replicator WITH LOGIN REPLICATION PASSWORD 'replicator';"

docker compose exec -T coordinator sh -c \
  'echo "host replication replicator 0.0.0.0/0 trust" >> /var/lib/postgresql/data/pg_hba.conf && psql -U postgres -d social_network -c "SELECT pg_reload_conf();"'
```

**Проверка Citus на стендбае (spike Task 2).** Риск «расширение Citus не даст
читать локальные таблицы на потоковом стендбае» не подтвердился: на обеих
репликах `pg_is_in_recovery() = t`, `count(*) FROM users = 495` — столько же,
сколько на координаторе; расширение `citus 14.2-1` загружено; `users` — обычная
локальная таблица (`relkind='r'`, в `pg_dist_partition` её нет), поэтому SELECT
по ней работает штатным PostgreSQL. Четыре подключения через `haproxy:5433`
вернули `495` и ушли на обе реплики по кругу. Fallback (убрать `citus` из
`shared_preload_libraries`) не потребовался.

На координаторе обе реплики видны в `pg_stat_replication` в состоянии
`streaming`, `sync_state=async`. После `kill -9` и повторного старта реплика
сама догоняет WAL: в финальном прогоне `started streaming WAL from primary`
появился через 1.34 с после старта контейнера.

### 2.2. HAProxy

Полный конфиг — `fault-tolerance/haproxy/haproxy.cfg`:

```haproxy
# HAProxy для отказоустойчивого доступа к координатору Citus:
# 5432 — запись в координатор, 5433 — чтение с потоковых реплик
# (при падении обеих реплик backup-координатор остаётся на чтение),
# 8404 — HTTP-страница статистики. Фронтенды 5432/5433 внутренние
# (только в сети docker), наружу выставлен только stats.

global
    log stdout format raw local0
    maxconn 1024

defaults
    log global
    mode tcp
    timeout connect 500ms
    timeout client 30s
    timeout server 30s
    retries 3
    option redispatch

frontend pg_rw
    bind *:5432
    default_backend pg_master

backend pg_master
    server coordinator coordinator:5432 check inter 1s fall 2 rise 2

frontend pg_ro
    bind *:5433
    default_backend pg_replicas

backend pg_replicas
    balance roundrobin
    server replica1 coordinator-replica-1:5432 check inter 500ms fall 2 rise 2
    server replica2 coordinator-replica-2:5432 check inter 500ms fall 2 rise 2
    server coordinator coordinator:5432 check backup

frontend stats
    bind *:8404
    mode http
    stats enable
    stats uri /stats
    stats refresh 2s
```

Пояснения:

- `mode tcp` и `check` в TCP-режиме — это L4-проверка доступности порта
  (`tcp-check connect`), а не `pgsql-check`: она не зависит от пароля, версии и
  состояния базы. Проверка не создаёт SQL-нагрузки.
- `pg_rw` (`:5432`) всегда ведёт в `coordinator`; при его падении записи
  отказывают — это ожидаемо, мастер не повышается (это было в прошлом ДЗ).
- `pg_ro` (`:5433`) — `roundrobin` по `replica1`/`replica2`; `coordinator`
  добавлен с флагом `backup` и включается только когда обе реплики недоступны.
- `retries 3` + `option redispatch`: HAProxy может повторить **установку
  TCP-соединения** на другом сервере, если подключение не удалось. Уже
  установленную сессию с отправленными данными он не переигрывает; для чтения
  это безопасно, для записи полагаемся на клиентские повторы.
- `timeout connect 500ms` ограничивает установку соединений к серверам (backend);
  `inter 500ms fall 2 rise 2` — интервал и пороги проверок реплик. Отдельный
  `timeout check` в конфиге не задан.
- `log stdout format raw local0` пишет переходы `Server ... is DOWN/UP` в stdout;
  они видны в `docker compose logs haproxy`.
- `stats` на `:8404` (`/stats`, CSV — `/stats;csv`) — доказательная база:
  статусы, `chkfail`, `chkdown`, `downtime`, `stot` по каждому серверу.

Измеренное время детекта в финальном прогоне — **3.589 с**: kill в
10:09:04.954, `replica1 is DOWN, reason: Layer4 timeout, check duration: 1001ms`
в 10:09:08.543. Это плата за `fall 2 × inter 500ms` и зависшую проверку;
подробнее — в разделе 5 и ограничениях.

### 2.3. Nginx

Полный конфиг — `fault-tolerance/nginx/nginx.conf`:

```nginx
# Nginx перед масштабируемым монолитом app (--scale app=N):
# раскидывает входящие на живые инстансы, при ошибке/таймауте
# переезжает на следующий (proxy_next_upstream), в ответ добавляет
# заголовок X-Upstream с фактическим адресом бэкенда.

events {}

http {
    # Docker DNS: перечитывать адреса app, чтобы видеть реплики после scale.
    resolver 127.0.0.11 valid=5s ipv6=off;

    upstream app_backend {
        # zone обязателен для динамической группы с resolve.
        zone app_backend 64k;
        server app:8000 resolve max_fails=1 fail_timeout=5s;
    }

    log_format ft '$time_iso8601 $request $status up=$upstream_addr ust=$upstream_status rt=$request_time';

    server {
        listen 80;

        access_log /dev/stdout ft;
        error_log /dev/stderr warn;

        location / {
            proxy_pass http://app_backend;
            proxy_next_upstream error timeout http_502 http_503 http_504;
            proxy_next_upstream_tries 3;
            proxy_connect_timeout 1s;
            add_header X-Upstream $upstream_addr always;
        }
    }
}
```

Пояснения:

- `resolver 127.0.0.11 valid=5s ipv6=off` — встроенный DNS Docker; `valid=5s`
  заставляет перечитывать имя `app` и подхватывать новые инстансы после scale.
- `zone app_backend 64k` — общая память для динамической группы; без неё
  `resolve` в `server` не работает.
- `server app:8000 resolve` — имя резолвится в рантайме, а не один раз при
  старте. Поэтому новые реплики `app` появляются в балансировке без рестарта
  Nginx.
- Балансировка — обычный round-robin.
- `proxy_next_upstream error timeout http_502 http_503 http_504` — повтор на
  следующем инстансе при сетевой ошибке, таймауте и 5xx. Для неидемпотентного
  POST, который уже ушёл в upstream, Nginx не повторяет запрос: клиент получает
  502 и повторяет сам (`ft_load.py` делает это в пределах `--retries`).
- `proxy_next_upstream_tries 3` ограничивает число попыток; `proxy_connect_timeout 1s`
  не даёт висеть на убитом инстансе.
- `add_header X-Upstream $upstream_addr always` возвращает фактический адрес
  инстанса; при внутреннем ретрае — список адресов через запятую. Это и есть
  источник `by_upstream` в сводке нагрузки.
- `log_format ft` с `up=`, `ust=`, `rt=` пишет access-log в stdout; строки видны
  в `docker compose logs nginx`.

**Динамический резолв.** Nginx был поднят в 10:06:05, а инстансы `app-2`/`app-3`
появились позже. В 10:06:59–10:07:04 двенадцать запросов `GET /docs` вернули три
разных адреса строго по кругу (по четыре на каждый) — без рестарта Nginx. Это и
есть доказательство динамического резолва. Тот факт, что новый контейнер `app-2`
после рестарта получил тот же IP, доказательством не является: Docker вправе
переиспользовать адрес, полагаться на это нельзя.

### 2.4. Пулы приложения (`database.py`)

После `kill -9` узла БД psycopg2-пул может хранить уже мёртвое соединение и
бесконечно выдавать его снова. Поэтому `get_db_connection` валидирует каждое
выданное соединение:

```python
cur = conn.cursor()
try:
    cur.execute("SELECT 1")
finally:
    cur.close()
...
except (psycopg2.OperationalError, psycopg2.InterfaceError):
    if conn is not None:
        pool.putconn(conn, close=True)
        logger.warning("битое соединение %s выброшено", role)
    if time.monotonic() > deadline:
        raise
    time.sleep(0.02)
```

- битое соединение выбрасывается из пула (`putconn(conn, close=True)`), а не
  возвращается; попытка повторяется в пределах существующего `timeout` (deadline);
- `put_db_connection` не возвращает в пул соединение с `closed == 1`, а тоже
  выбрасывает его;
- для реплик сохранён round-robin по пулам и fallback на мастер, если пул реплик
  не создался;
- поведение юнит-тестов зафиксировано в `tests/test_database_pool.py` (7 тестов:
  выброс битого при выдаче, повтор в пределах deadline, discard `closed`,
  возврат в пул-владелец, put без owner → master, fallback реплики на мастер,
  конкурентная инициализация).
- бюджет соединений: `DB_POOL_MAX=8` на пул; два пула (мастер и реплики) × 8 ×
  3 инстанса `app` = 48, вместе с chat/worker — около 88 при
  `max_connections=100`. Дефолт 20 на пул дал бы 120 только от `app`.

Именно этот механизм дал warning в калибровочном прогоне (раздел 4.3). В финальном
прогоне во время нагрузки warning не появился. Вероятная причина — HAProxy
перенаправлял новые подключения на живую реплику после redispatch, и пул не
получал мёртвое соединение; это гипотеза, отдельно она не измерялась. Warning в
калибровочном прогоне доказывает только сам механизм выброса битого соединения.

## 3. Условия экспериментов

| Параметр | Значение |
| --- | --- |
| Стенд | `docker compose up -d --build`, `app` в трёх инстансах (`--scale app=3`) |
| Вход нагрузки | `http://nginx` (внешне — `http://localhost:8080`) |
| Длительность | 90 с |
| Потоки | 8 |
| Повторы клиента | `--retries 5`, пауза 0.05 с |
| Смесь запросов | `GET /user/get/{id}`, `GET /user/search`, `POST /perf/write`; каждый ~50-й запрос потока — `POST /user/register` |
| Подготовка | 20 пользователей `ftload_<uuid4>` + логин |
| База | координатор + 2 потоковые реплики за HAProxy; `REPLICA_URLS=haproxy:5433` |

Таймлайн финального прогона (UTC, T0 = 10:08:49.905):

| T | Время | Событие |
| --- | --- | --- |
| T0 | 10:08:49.905 | старт `ft_load.py` через `http://nginx` |
| T+15 | 10:09:04.954 | `docker kill -s KILL social_coord_replica1` |
| +3.6 с | 10:09:08.543 | HAProxy: `replica1 is DOWN, reason: Layer4 timeout` |
| T+30 | 10:09:19.905 | `docker compose start coordinator-replica-1` |
| +1.3 с | 10:09:21.247 | реплика: `started streaming WAL from primary` |
| +2.7 с | 10:09:22.557 | HAProxy: `replica1 is UP` (rise 2) |
| T+45 | 10:09:34.917 | `docker kill -s KILL social-app-2` |
| T+60 | 10:09:49.954 | `docker compose up -d --scale app=3 app` (app-2 поднят ~10:09:52.9) |
| T+90 | 10:10:20.108 | конец нагрузки: `ft-load` завершился с кодом 0 |
| после | 10:10:23 | снимок stats, `write_test` на координаторе и обеих репликах |

Команды эксперимента:

```bash
# нагрузка (one-off контейнер, портов не публикует)
docker compose run -d --rm --name ft-load -e PYTHONUNBUFFERED=1 app \
  python scripts/ft_load.py --base-url http://nginx --seconds 90 \
  --threads 8 --retries 5 --out scripts/data/ft_run2.csv

# T+15: убить реплику
docker kill -s KILL social_coord_replica1

# T+30: вернуть реплику
docker compose start coordinator-replica-1

# T+45: убить инстанс приложения
docker kill -s KILL social-app-2

# T+60: вернуть третий инстанс
docker compose up -d --scale app=3 app
```

Про `kill -9`: SIGKILL неприменим к PID 1 **изнутри** PID-namespace — ядро
игнорирует такие сигналы для init-процесса, поэтому `docker exec ... kill -9 1`
не останавливает postgres/uvicorn. Использован `docker kill -s KILL <container>`
с хоста — тот же SIGKILL, но доставленный runtime'ом снаружи namespace; в первом
стендовом прогоне `exit=137` подтверждён `docker inspect`. В образе `app` бинаря
`kill` вообще нет.

Статусы в финальном прогоне: `coordinator-replica-1/2` — `Up (healthy)`;
`app-1/2/3` — `Up` без пометки healthy, потому что healthcheck у сервиса `app`
нет. Это не ошибка, но и не readiness-проверка: Nginx узнаёт о живости инстанса
только по ошибкам соединения.

## 4. Логи системы

### 4.1. HAProxy: DOWN и UP

```text
2026-12-09T10:09:08.543064604Z Server pg_replicas/replica1 is DOWN, reason: Layer4 timeout,
  check duration: 1001ms. 1 active and 1 backup servers left.
  1 sessions active, 0 requeued, 0 remaining in queue.
2026-12-09T10:09:22.557438619Z Server pg_replicas/replica1 is UP, reason: Layer4 check passed,
  check duration: 0ms. 2 active and 1 backup servers online.
  0 sessions requeued, 0 total in queue.
```

Снимки stats по серверам (полные CSV — в артефактах прогона):

| Снимок | `pg_master` coordinator | replica1 | replica2 | coordinator в `pg_replicas` (backup) |
| --- | --- | --- | --- | --- |
| before | UP, stot=10 465 | UP, stot=5 966, chkfail=5 | UP, stot=7 164 | UP, bck=1, stot=0 |
| t18 (kill + 3 с) | UP, stot=11 035 | `UP 1/2`, chkfail=6, `L4TOUT` | UP, stot=7 539 | UP, bck=1, stot=0 |
| t35 (реплика стартовала) | UP, stot=11 502 | DOWN, chkfail=7, chkdown=4, downtime=43 | UP, stot=8 063 | UP, bck=1, stot=0 |
| t48 (убит app-2) | UP, stot=12 156 | UP, chkfail=7, downtime=44 | UP, stot=8 497 | UP, bck=1, stot=0 |
| after | UP, stot=13 937 | UP, stot=7 998 | UP, stot=9 786 | UP, bck=1, stot=0 |

`UP 1/2` в снимке t18 — состояние на момент снятия CSV: одна из двух проверок
уже падала, но сервер ещё числился UP. Лог HAProxy в ту же секунду фиксирует
DOWN (10:09:08.543), а к следующему снимку сервер уже DOWN. `downtime` вырос
с 30 до 44 с — это ровно 14 с простоя replica1. `coordinator` в `pg_replicas`
всё время имел `stot=0`: backup-путь в этом прогоне не понадобился, чтение
держала replica2. После возврата реплики счётчики `stot` продолжили расти,
ошибок проверки нет.

### 4.2. Nginx: ретраи и 502

Финальный прогон, все строки с не-200 клиентским статусом или составным
upstream (то есть все 5xx и ретраи) за время нагрузки; адреса контейнеров
заменены именами инстансов, исходные строки — в `nginx.log`:

```text
10:09:34.947 POST /user/register 502 up=app-2 ust=502 rt=0.089
10:09:34.947 POST /user/register 502 up=app-2 ust=502 rt=0.142
10:09:34.950 GET /user/get/4938  200 up=app-2, app-3 ust=502, 200 rt=0.011
```

- Два POST получили 502 в секунду kill `app-2`: запрос уже был отправлен в
  убитый процесс, Nginx не повторяет неидемпотентный POST после отправки.
  Клиент (`--retries 5`) повторил регистрацию и получил 201 — это `errors_raw=2`
  при `errors=0`.
- GET переехал прозрачно: `ust="502, 200"`, в `X-Upstream` два адреса —
  сначала убитый `app-2`, затем живой `app-3`.
- В error-log этим строкам соответствует `upstream prematurely closed connection
  while reading response header from upstream`; после kill новых 5xx нет.

В первом стендовом прогоне (не финальный) наблюдался и второй тип
ретрая — по connect-timeout, когда запрос ещё не ушёл в upstream:

```text
09:52:55 POST /perf/write 201 up=app-2, app-1 ust=504, 201 rt=1.014
09:53:02 POST /perf/write 201 up=app-2, app-1 ust=504, 201 rt=1.011
```

Это подтверждает, что `proxy_next_upstream` для POST работает, пока запрос
безопасно повторить; после отправки — нет.

### 4.3. Warning `database.py` (калибровочный прогон)

В финальном прогоне во время нагрузки warning'ов пула не было. Почему именно —
по логам не доказано: вероятно, новые подключения через HAProxy уходили на
живую реплику после redispatch (это гипотеза, отдельно не измерялась). Механизм
выброса битого соединения зафиксирован в **калибровочном** прогоне (не в
финальном; явно помечено):

```text
# калибровочный прогон, 09:48:34
2026-12-09 09:48:34,202 WARNING database: битое соединение replica выброшено
09:48:34 GET /user/search?... 500 up=app-3 ust=500 rt=0.005
```

В калибровочном прогоне остался `errors=1`: один запрос клиент так и не
восстановил после всех повторов. Это не отменяет доказательство
warning-механизма: строка WARNING фиксирует именно выброс битого соединения при
выдаче из пула, а 500 в ту же секунду показывает, что часть запросов в момент
обрыва упала и была повторена клиентом (но не все). Итог: warning-механизм
доказан калибровочным прогоном, финальный прогон прошёл без warning'ов и с
`errors=0`.
В `app.log` финального прогона за весь запуск есть один warning — в 10:08:43,
до T0 (T0 = 10:08:49.9); он относится к подготовке пула, а не к эксперименту.
Во время самого эксперимента warning'ов и ERROR нет.

## 5. Результаты

### 5.1. Сводка нагрузки

```text
load summary: {'seconds': 90, 'threads': 8, 'retries': 5,
 'total': 68810, 'errors_raw': 2, 'errors': 0,
 'by_upstream': {'app-1': 25009, 'app-2': 18792, 'app-3': 25012}}
exit_code=0
```

- всего запросов — **68 810**;
- ошибок после повторов — **0** (exit code 0); сырых ошибок — **2**;
- RPS: среднее **764.6**, максимум **894**, минимум по ненулевым **6**,
  абсолютный минимум **0**;
- p95 в норме 14–25 мс, максимум **2022.81 мс** — в секунду kill реплики.

### 5.2. Окна прогона

Все окна ниже — half-open: начало включено, конец не включён (`[from, to)`).

| Окно | Время (UTC) | RPS avg | p50 avg, мс | p95 avg, мс | errors_raw | errors |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| baseline | `[10:08:49, 10:09:04)` | 822.9 | 4.75 | 16.80 | 0 | 0 |
| kill replica1 | `[10:09:04, 10:09:09)` | 178.8 | 2.55 | 410.89 (max 2022.81) | 0 | 0 |
| replica1 DOWN | `[10:09:09, 10:09:22.5)` | 838.9 | 4.63 | 16.23 | 0 | 0 |
| replica1 UP | `[10:09:22.5, 10:09:34)` | 836.3 | 4.76 | 15.72 | 0 | 0 |
| kill app-2 | `[10:09:34, 10:09:52)` | 671.1 | 6.87 | 20.65 | 2 | 0 |
| app-2 восстановлен | `[10:09:52, 10:10:19)` | 835.2 | 4.73 | 15.80 | 0 | 0 |
| весь прогон | `[10:08:49, 10:10:19)` | 764.6 | — | 15–25 (max 2022.81) | 2 | 0 |

Посекундно окно kill реплики:

```text
10:09:04  193 RPS
10:09:05    0 RPS
10:09:06    6 RPS, p95 = 2022.81 ms
10:09:07    0 RPS
10:09:08  695 RPS
```

Падение `app-2` стоило примерно 18 секунд пониженной пропускной способности
(671 RPS вместо ~835): треть инстансов выбыла, Nginx перенаправлял трафик на два
живых. Клиентских ошибок в этом окне нет, `errors_raw` вырос только на двух
POST, которые клиент повторил.

### 5.3. `by_upstream` — это попытки, а не успешные запросы

`X-Upstream` содержит адреса **всех** upstream-попыток логического запроса
(при ретрае — через запятую), поэтому сумма по инстансам не равна числу
успешных запросов:

| Инстанс | Значение | Пояснение |
| --- | ---: | --- |
| app-1 | 25 009 | |
| app-2 | 18 792 | 18 789 успешных + 3 неудачных upstream-попытки |
| app-3 | 25 012 | |
| **сумма** | **68 813** | `total` 68 810 + 3 |

Расшифровка +3: два клиентских ретрая POST (`502 → 201`) дали по два адреса
(по +1 каждый), один прозрачный ретрай GET (`502 → 200`) дал два адреса
(+1). Итого 68 810 + 2 + 1 = 68 813. Это ожидаемая семантика, а не потерянные
или лишние запросы. `app-2` после рестарта получил тот же IP, но это не влияет
на учёт: адрес тот же, инстанс новый.

### 5.4. Критерии

| Критерий | Результат |
| --- | --- |
| Клиент с повторами без ошибок в оба окна аварии | **выполнен**: `errors=0`, exit code 0 |
| RPS не обнуляется | **не выполнен**: 193 → 0 → 6 → 0 → 695 RPS, p95 в пике 2022.81 мс |
| HAProxy логирует DOWN/UP | выполнен: DOWN 10:09:08.543, UP 10:09:22.557 |
| Nginx логирует ретраи | выполнен: `ust="502, 200"`, 2×502 POST восстановлены клиентом |
| Сходимость репликации `write_test` | подтверждена: count/max = 92 450 на всех трёх узлах; row-level целостность не проверялась |
| HAProxy detection | 3.589 с (kill 10:09:04.954 → DOWN 10:09:08.543) |

**Критерий «RPS не обнулялся» честно не выполнен.** В окне kill реплики пять
секундных окон дали 193 → 0 → 6 → 0 → 695 RPS; p95 в пике ~2 с. Клиентских
ошибок при этом нет. Причина — established-соединения и новые коннекты к уже
убитому узлу висят, пока HAProxy не пометит его DOWN. Измеренный детект —
**3.589 с**, а не ~1 с: сказываются зависшая проверка (check duration 1001 мс) и
`fall 2` при `inter 500ms`. Переход с `inter 1s` на `500ms` дал лишь небольшое
улучшение (в первом прогоне детект был ~4.5 с). Контроллер принял критерий как
«кратковременная деградация на время health-check»: после DOWN пропускная
способность восстанавливается сразу, ошибок клиент не видит.

### 5.5. Целостность и регрессия

После прогона `write_test` на всех трёх узлах:

```text
coordinator   count=92450  max(id)=92450
replica1      count=92450  max(id)=92450
replica2      count=92450  max(id)=92450
```

`count` и `max(id)` совпадают на координаторе и обеих репликах — сходимость
репликации подтверждена. Row-level целостность (нет потерь/дублей) не
проверялась: при at-least-once запись может дублироваться, а `count = max(id)`
этого не выявляет. Дубли диагностических записей допустимы by design.

Регрессия на новом пути БД через HAProxy:

- `pytest tests/` — **91 passed**, 2 deprecation warnings, 5.62 с;
- `verify_chat.py` — **6/6 PASS** (v1, pagination, compatibility, long_list 250,
  request_id, sharding tarantool-1/2);
- `verify_feed.py` и `verify_ws.py` — прогон на стенде отдельным шагом после
  фикса (Task 5.3, выполняет контроллер), в этот прогон не входят.

Масштабирование и балансировка подтверждены: `by_upstream` дал примерно равные
доли app-1/app-3 (25 009 / 25 012), app-2 недобрал из-за 18 секунд простоя;
12 запросов `/docs` после первоначального scale вернули три адреса по кругу без
рестарта Nginx. HAProxy stats: replica2 и координатор UP всё время, backup-
координатор не использовался (`stot=0`).

## 6. Ограничения

1. **Асинхронная репликация.** `sync_state=async`: реплики могут отставать, а
   чтение с реплики не гарантирует read-after-write. Потеря мастера и повышение
   реплики в этом ДЗ не выполняются.
2. **Только локальные таблицы.** Читающая нагрузка ходит по `users` — обычной
   локальной таблице. Распределённые таблицы Citus (например, `messages`) на
   стендбае не входят в read-path; проверен только count, а не чтение через API.
3. **Detection 3.589 с.** Это реальная плата за `fall 2` и зависшую проверку:
   два окна нулевого RPS и p95 ~2 с при kill реплики. Следующий шаг —
   `fall 1` и явный `timeout check`; цена — риск ложных срабатываний на
   кратковременных сетевых всплесках.
4. **At-least-once.** `POST /perf/write` повторяется клиентом, поэтому дубли
   строк `write_test` возможны. Проверка `count`/`max(id)` подтверждает
   сходимость репликации, но не row-level целостность: потери или дубли
   отдельных строк ею не проверяются.
5. **`docker kill -s KILL`, а не `kill -9` изнутри.** SIGKILL для PID 1 в
   собственном PID-namespace игнорируется; использован SIGKILL, доставленный
   Docker снаружи. Для стенда это эквивалентно kill -9 процесса postgres/uvicorn.
6. **У `app` нет healthcheck.** Контейнеры `app-1/2/3` — `Up`, но не `healthy`;
   readiness-проверки нет, Nginx узнаёт о проблеме только по ошибке соединения.
   Реплики координатора, наоборот, имеют `pg_isready` и healthy.
7. **Nginx 1.27.5.** Директива `resolve` в `server` требует nginx 1.27.3+; на
   более старом образе конфиг не заработает. В проекте зафиксирован
   `nginx:1.27.5-alpine`.
8. **Совпадение IP после рестарта — не доказательство DNS-резолва.** Новый
   `app-2` получил тот же адрес, что и убитый, но это лишь переиспользование IP
   Docker'ом. Динамический резолв доказан первоначальным scale: Nginx поднят
   раньше app-2/app-3, двенадцать запросов `/docs` в 10:06:59–10:07:04 дали три
   адреса по кругу без рестарта Nginx.
9. **Setup свежего volume не проверялся.** На существующем volume роль
   `replicator`, строка `pg_hba` и `pg_reload_conf` применены вручную и
   проверены. Для свежего volume это должен делать
   `scripts/coordinator_replication.sql` при инициализации — ожидание, а не
   измеренный факт.
10. **Backup-координатор в `pg_replicas` не проверен в бою.** Обе реплики
    одновременно не падали: `coordinator` имел `bck=1` и `stot=0`. Fallback
    чтения на мастер при отказе обеих реплик — логика конфига, а не результат
    эксперимента.
11. **2×502 POST — ожидаемое поведение Nginx.** Неидемпотентный POST, уже
    отправленный в убитый инстанс, не повторяется; клиент повторяет сам, поэтому
    `errors_raw=2`, а `errors=0`. Если нужен ноль сырых ошибок, потребуется
    контролируемый retry записи с риском дубля — это отдельное решение.
12. **Нет TLS, rate limiting и Prometheus-метрик для HAProxy/Nginx.** По
    условиям задания доказательная база — stats-страница и логи.
13. **Лабораторные упрощения HAProxy/Nginx.** `haproxy:2.9-alpine` уже EOL
    (в проде — LTS-ветка), stats `:8404` открыт без авторизации, а `X-Upstream`
    раскрывает внутренние адреса инстансов. В проде stats закрывают
    auth/сетью, заголовок убирают, версию поднимают до поддерживаемой.

## 7. Воспроизведение

Кратко; подробные команды — в README, раздел «ДЗ „Отказоустойчивость
приложений"».

```bash
# 1. Запуск (свежий volume: роль и pg_hba создаст init-скрипт)
docker compose up -d --build

# 2. Существующий volume координатора: разово выполнить две команды setup
#    (CREATE ROLE + pg_hba + pg_reload_conf) — см. раздел 2.1 и README,
#    затем повторить up -d --build.

# 3. Три инстанса приложения; портов app не публикует
docker compose up -d --scale app=3 app

# 4. Проверки
docker compose exec -T coordinator psql -U postgres -d social_network \
  -c "SELECT application_name, state, sync_state FROM pg_stat_replication;"
docker compose exec -T coordinator-replica-1 psql -U postgres -d social_network \
  -c "SELECT pg_is_in_recovery(), count(*) FROM users;"
curl -s http://localhost:8404/stats          # HAProxy stats: оба сервера UP
curl -s -o /dev/null -w '%{http_code}\n' http://localhost:8080/docs

# 5. Нагрузка и аварии — команды из раздела 3:
#    ft_load.py --seconds 90 --threads 8 --retries 5 --base-url http://nginx,
#    docker kill -s KILL social_coord_replica1,
#    docker compose start coordinator-replica-1,
#    docker kill -s KILL social-app-2,
#    docker compose up -d --scale app=3 app.

# 6. Итоги: summary ft_load.py (errors=0), логи
# HAProxy дублирует событие: raw-строка + WARNING (syslog)
docker compose logs haproxy | grep -E 'is (DOWN|UP)'
# только композитные строки (внутренние ретраи Nginx), не все запросы
docker compose logs nginx | grep -E 'ust=[0-9]+, '
docker compose exec -T coordinator psql -U postgres -d social_network \
  -c "SELECT count(*), max(id) FROM write_test;"

# 7. Вернуть штатный масштаб
docker compose up -d --scale app=1 app
```

Артефакты стенда (CSV нагрузки, логи HAProxy/Nginx/app, снимки stats, счётчики
`write_test`) в репозиторий не коммитятся: это сырые данные прогона. В отчёте
использованы финальный прогон и калибровочный фрагмент первого стендового
прогона (явно помечен в разделе 4.3).
