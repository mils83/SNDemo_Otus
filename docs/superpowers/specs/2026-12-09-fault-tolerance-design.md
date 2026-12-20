# Дизайн: ДЗ «Отказоустойчивость приложений» (HAProxy + Nginx)

## Намерение и зачем

Выполнить домашнее задание курса на базе текущего проекта как его развитие: у полного
стека (Citus-координатор + воркеры, Redis, RabbitMQ, WS, чат-сервис, Tarantool, монолит
`app`) появляются потоковые реплики PostgreSQL-координатора, HAProxy перед репликами,
Nginx перед несколькими инстансами монолита — и под нагрузкой проводятся аварийные
отключения (`kill -9` реплики и `kill -9` инстанса приложения) с проверкой, что система
продолжает обслуживать запросы. Форма сдачи — отчёт с конфигурациями HAProxy/Nginx,
условиями эксперимента и логами.

## Цели / не-цели / анти-цели

**Цели**

1. Два потоковых стендбая координатора Citus (`coordinator-replica-1/2`, тот же образ
   `citusdata/citus:14.2.0-pg17`), данные — в named volumes.
2. HAProxy в основном compose: фронтенд записи `:5432` → координатор; фронтенд чтения
   `:5433` → реплики round-robin + координатор как `backup`; health-check'и, stats
   `:8404`, логи в stdout (видны в `docker compose logs haproxy`).
3. Nginx перед монолитом: `app` масштабируется (`--scale app=3`), upstream по
   DNS-имени сервиса, `proxy_next_upstream` с ретраем, заголовок `X-Upstream` и
   access-log с `$upstream_addr/$upstream_status` — доказательная база балансировки.
4. Приложение: `DB_HOST=haproxy:5432`, `REPLICA_URLS=haproxy:5433`; доработка
   `database.py` — валидация соединений при выдаче и выброс битых после падения узла
   (иначе после `kill -9` часть чтений падает 500).
5. Нагрузка `scripts/ft_load.py` через Nginx: смесь чтения (`GET /user/get`,
   `/user/search` — реплики) и записи (`/user/register`, `/login`, `POST /perf/write` —
   мастер); per-second CSV и распределение ответов по `X-Upstream`.
6. Эксперименты под нагрузкой: T+15 `kill -9` реплики, T+35 `kill -9` инстанса `app`;
   критерий — клиент с повторами (см. §6) без ошибок, RPS не обнуляется,
   HAProxy/Nginx логируют переходы.
7. Отчёт `docs/reports/report_fault_tolerance.md` (конфиги, условия, логи, выводы) и
   раздел README; ветка `hw-fault-tolerance` от `dev`.

**Не-цели**

- Убийство мастера/повышение реплики — сделано в прошлом ДЗ (репликация).
- Масштабирование chat/worker/ws и HAProxy для AMQP — не требуется заданием.
- Prometheus/Grafana для HAProxy/Nginx — доказательная база в stats-странице и логах.
- DNS-балансировка, TLS, rate limiting.

**Анти-цели (провал)**

- Данные реплик в слое контейнера (должны переживать рестарты — named volumes).
- Приложение читает реплики в обход HAProxy.
- Эксперимент без собранных логов HAProxy/Nginx (критерий «логи работы системы»).
- В нагрузке во время аварии стабильные 500 (значит, не выполнена доработка пулов).
- Сломанные существующие сценарии: pytest, verify-скрипты, прошлые ДЗ в README.

## Ограничения

- Практические прогоны — на DockerHost по SSH (`.superpowers/remote-env.md`, не
  коммитится); README/отчёт/скрипты — только `localhost`.
- Перед коммитом — проверка staged-файлов по `.superpowers/hygiene-pattern.txt`.
- Координатор работает с `wal_level=logical` (нужно ребалансеру Citus) — для
  потоковой репликации это допустимо (логический уровень включает физический WAL).
- Для существующего volume координатора нужен разовый setup репликации (роль +
  правило pg_hba) — как уже принято для схем диалогов; на свежем volume всё делает
  init-скрипт.
- `docker-compose.citus.yml` — заглушка-`include` основного: новые сервисы
  подхватываются автоматически.
- Лабораторные креды (`postgres/postgres`, `replicator/replicator`, trust) —
  осознанное упрощение стенда.
- Технический риск: Citus-расширение на standby-координаторе. Нагрузка читает только
  локальную таблицу `users`, но поведение нужно подтвердить на стенде рано
  (план, Task 2); fallback — на репликах отключить `shared_preload_libraries = citus`
  (локальные таблицы продолжат работать штатным PostgreSQL).

## Рассмотренные подходы

**Куда встраивать топологию.**
1. В основной `docker-compose.yml` (выбран пользователем): проект развивается, стек
   единый; существующий volume требует разового setup — это уже принятая практика.
2. Отдельный overlay-`include` — два способа запуска, хрупкие оверрайды
   (`container_name`/порты), меньше развития проекта. Отвергнут.

**Что реплицируем.** Только координатор Citus (там `users/friends/posts/write_test`,
которые читает монолит). Альтернатив нет: отдельный vanilla-PostgreSQL кластер не
совместим со схемой проекта, реплики воркеров не являются целью задания.

**HAProxy.** Два фронтенда (`:5432` запись → координатор, `:5433` чтение → реплики +
`backup` координатор) — выбран: приложение имеет единую точку входа в БД, при падении
обеих реплик чтения не отказывают. Вариант «только ro через HAProxy, запись напрямую»
отвергнут как менее полный.

**Nginx.** Upstream `app:8000` (resolver DNS композа при старте видит все реплики),
round-robin, `proxy_next_upstream error timeout http_502 http_503 http_504` +
`proxy_next_upstream_tries 3`, заголовок `X-Upstream` — выбран как стандартный и
доказуемый логами вариант. Альтернатив, меняющих картину, нет.

**Соединения приложения при падении реплики.** Валидация `SELECT 1` при выдаче из
пула с выбросом битого соединения и повторной попыткой (в существующий deadline) +
выброс `closed`-соединений при возврате — выбран. Варианты «перезапускать app вручную»
(прошлое ограничение) и «полагаться только на HAProxy» отвергнуты: без валидации
psycopg2-пул вечно раздаёт мёртвые соединения.

## Проработанное «как»

### 1. Топология

```
                        ┌─ coordinator-replica-1 (стендбай, только чтение)
   клиент ──► nginx:8080 ──► app ×3 (8000) ──► haproxy:5432 ──► coordinator (rw)
        │                    │                 └─ haproxy:5433 ──► coordinator-replica-1/2 (ro, rr)
        │                    │                                        └─ coordinator (backup)
        │                    └─► chat ──► tarantool-1/2, coordinator (проверка получателя)
        └── (feed: redis/rabbitmq/worker/ws — без изменений)
```

- Полный стек остаётся: координатор, воркеры Citus, Redis, RabbitMQ, WS, chat,
  Tarantool; добавляются `coordinator-replica-1/2`, `haproxy`, `nginx`; `app` лишается
  `container_name` и публикуется двумя маппингами `"8000:8000"` и `"8004-8005:8000"`
  (порты 8001-8003 заняты `ws`): один инстанс — как раньше на 8000, три инстанса —
  8000/8004/8005 (compose раздаёт записи списка по инстансам по порядку).
- `worker`/`chat`/`ws` по-прежнему ходят в БД напрямую (`coordinator:5432`) — их
  отказоустойчивость вне рамок задания.

### 2. Реплики координатора

- Сервисы `coordinator-replica-1/2`: образ `citusdata/citus:14.2.0-pg17`,
  `entrypoint: bash /opt/bootstrap.sh` (обновлённый вариант из прошлого ДЗ:
  `pg_basebackup -R -X stream -U replicator -h coordinator`, `application_name`
  `coord_replica_a/b` в `primary_conninfo`), named volumes
  `coordinator_replica1_data`/`coordinator_replica2_data`, healthcheck `pg_isready`.
- Setup репликации на координаторе:
  - свежий volume: новый init-скрипт (SQL, паттерн `master-init.sql` из прошлого ДЗ:
    `CREATE ROLE replicator LOGIN REPLICATION PASSWORD 'replicator'` + `\! echo 'host
    replication replicator 0.0.0.0/0 trust' >> $PGDATA/pg_hba.conf`), монтируется в
    `/docker-entrypoint-initdb.d/` третьим;
  - существующий volume: две документированные команды (`docker compose exec`
    psql + append pg_hba + `pg_reload_conf`), применяются один раз (README).
- Риск Citus на standby: первая проверка в плане — `SELECT` по `users` на реплике и
  через HAProxy; fallback описан в ограничениях.

### 3. HAProxy (`fault-tolerance/haproxy/haproxy.cfg`)

- `global`: `log stdout format raw local0`, maxconn.
- `defaults`: `mode tcp`, `timeout connect 1s`, `timeout client 30s`, `timeout
  server 30s`, `retries 2`, `option redispatch`, `log global`.
- `frontend pg_rw` (`bind *:5432`) → `backend pg_master`: `server coordinator
  coordinator:5432 check inter 1s fall 2 rise 2`.
- `frontend pg_ro` (`bind *:5433`) → `backend pg_replicas`:
  `server replica1 coordinator-replica-1:5432 check inter 1s fall 2 rise 2`,
  `server replica2 coordinator-replica-2:5432 check inter 1s fall 2 rise 2`,
  `server coordinator coordinator:5432 check backup`.
- `frontend stats` (`bind *:8404`, `mode http`): `stats enable`, `stats uri /stats`,
  `stats refresh 2s`; наружу `8404:8404`.
- health-check — `tcp-check connect` (не pgsql-check: не зависит от пароля/версии).
- Логи — stdout: переходы `Server ... is DOWN/UP` видны в `docker compose logs
  haproxy`; stats-CSV (`/stats;csv`) снимается до/после экспериментов для отчёта.

### 4. Nginx (`fault-tolerance/nginx/nginx.conf`)

- `upstream app_backend { server app:8000 max_fails=1 fail_timeout=5s; }` — имя
  сервиса резолвится во все адреса реплик при старте; round-robin по умолчанию.
- `location /`: `proxy_pass http://app_backend;`, `proxy_next_upstream error timeout
  http_502 http_503 http_504;`, `proxy_next_upstream_tries 3;`,
  `proxy_connect_timeout 1s;`, `add_header X-Upstream $upstream_addr always;`.
- `log_format ft` — `$time_iso8601 $request $status up=$upstream_addr
  ust=$upstream_status rt=$request_time`; `access_log /dev/stdout ft; error_log
  /dev/stderr warn;` — видны в `docker compose logs nginx`. При убитом инстансе в
  access-log строки `up="ip1:8000, ip2:8000" ust="502, 200"`, в error-log —
  `connect() failed (111: Connection refused)`.

### 5. Приложение и пулы (`database.py`)

- Compose (`app`): `container_name` удалён; публикация портов — `"8000:8000"` и
  `"8004-8005:8000"` (см. §1: 8001-8003 заняты `ws`); env `DB_HOST: haproxy`,
  `DB_PORT: 5432`, `REPLICA_URLS: "haproxy:5433"`; depends_on дополняется
  `haproxy: condition: service_healthy`.
- `database.py`:
  - `get_db_connection`: после `pool.getconn()` — валидация `SELECT 1`; при
    `psycopg2.OperationalError/InterfaceError` соединение выбрасывается
    (`pool.putconn(conn, close=True)`), попытка повторяется в пределах существующего
    deadline (лог `warning` при выбросе — доказательство в логах приложения);
  - `put_db_connection`: `closed`-соединения не возвращаются в пул (discard).
  - Поведение для одиночного/репликационного стендов не меняется (REPLICA_URLS с
    несколькими URL по-прежнему поддерживается; валидация выгодна всем).
- Юнит-тесты `tests/test_database_pool.py`: выброс битого соединения при выдаче,
  повторная выдача здорового, discard `closed` при возврате (фейки, без сети).

### 6. Нагрузка `scripts/ft_load.py`

- Через Nginx (`--base-url http://nginx`, по умолчанию `http://localhost:8080`):
  разовая регистрация ~20 пользователей и логин; потоки (по умолчанию 8) шлют смесь:
  `GET /user/get/{id}` (id из зарегистрированных), `GET /user/search` (по их именам),
  `POST /perf/write` (запись на мастер), изредка `POST /user/register`.
- Политика повторов (клиент «реалистичный»): упавший запрос повторяется до
  `--retries` раз (по умолчанию **5**, переопределяется параметром запуска);
  повторяются только идемпотентные GET; `400 already registered` при повторной
  регистрации считается успехом (запись уже прошла до падения инстанса).
- Per-second CSV: `ts,rps,p50_ms,p95_ms,errors_raw,errors` — `errors_raw` — ошибки
  до повторов (сырой эффект аварии), `errors` — после повторов (видимая доступность).
  Отдельно — счётчик ответов по значению `X-Upstream` (распределение по инстансам
  `app`) и сводка в конце (exit 0 только при `errors == 0`).
- Артефакты — в `scripts/data/`, в репозиторий не коммитятся.

### 7. Эксперименты (протокол для отчёта)

1. Подъём: `docker compose up -d --build --scale app=3` (+ разовый setup репликации
   на существующем volume); проверки: реплики `pg_is_in_recovery()=t` и `streaming`,
   HAProxy stats: оба сервера `UP`, Nginx `/docs` → 200.
2. `ft_load.py --seconds 60 --threads 8` (из `docker compose run --rm app python
   scripts/ft_load.py ...`).
3. T+15: `docker exec <replica-1> kill -9 1` (postgres — PID 1) → HAProxy через
   `inter 1s fall 2` помечает сервер `DOWN`, чтения уходят на вторую реплику.
4. T+30: `docker compose start coordinator-replica-1` → стендбай догоняет WAL,
   HAProxy `UP`.
5. T+35: `docker exec <app-2> kill -9 1` → Nginx ретраит на живые инстансы.
6. T+45: `docker compose up -d --scale app=3 app` — третий инстанс возвращён.
7. T+60: итог CSV (ожидание: `errors == 0` после повторов, RPS без провалов;
   `errors_raw` показывает окна аварий и объясняется логами), снятие stats-CSV
   HAProxy, копия логов (`docker compose logs haproxy nginx`) в evidence.
- Критерии: клиент с повторами (по умолчанию 5) без ошибок в оба окна аварии;
  HAProxy-лог показывает DOWN/UP; nginx access-log — ретраи (`ust="502, 200"`) и
  равномерность `X-Upstream`; целостность: `write_test` на мастере и репликах
  совпадает.

### 8. Отчёт и README

- `docs/reports/report_fault_tolerance.md`: топология, конфигурации HAProxy и Nginx
  (полные тексты + пояснения), условия экспериментов (временная шкала, команды,
  параметры нагрузки), логи системы (HAProxy DOWN/UP, nginx retry-строки, выбросы
  соединений в логах app), таблица результатов, ограничения (citus-on-standby,
  async-репликация, резервный мастер в ro-бэкенде), воспроизведение.
- README: раздел ДЗ (запуск, `--scale app=3`, setup репликации для существующего
  volume, команды экспериментов) и ссылка на отчёт.

### 9. Порядок реализации

1. Compose + конфиги: `coordinator-replica-1/2`, `haproxy`, `nginx`, правки `app`
   (порты/container_name/env/depends_on), setup-скрипт координатора.
2. Ранняя проверка риска: подъём реплики на стенде, `SELECT` по `users` напрямую и
   через HAProxy; при неудаче — fallback (снять `citus` из preload на репликах).
3. `database.py`: валидация/выброс соединений + юнит-тесты.
4. `scripts/ft_load.py` (смесь, CSV, `X-Upstream`).
5. Стендовые прогоны: setup существующего volume, эксперименты по протоколу 7,
   сбор логов/CSV, скриншот/снимки HAProxy stats.
6. Проверки: pytest на стенде, smoke прошлых сценариев (verify_chat и пр. не ломать).
7. Отчёт, README, гигиена, коммиты в `hw-fault-tolerance`.

## Уточнения после проверки дизайна

1. Публикация `app` — `"8000:8000"` + `"8004-8005:8000"` (не 8000-8002): порты
   8001-8003 заняты `ws`, прошлые ДЗ не ломаем. Compose раздаёт записи списка
   инстансам по порядку: один инстанс — только 8000, три — 8000/8004/8005.
2. Критерий доступности — клиент с настраиваемыми повторами: `--retries` (дефолт 5,
   параметр запуска), повторяются только идемпотентные GET; `400 already
   registered` при повторной регистрации — успех. CSV: `errors_raw` (до повторов,
   сырой эффект аварии) и `errors` (после повторов); exit 0 при `errors == 0`.
   Жёсткий «0 ошибок с первого запроса» отвергнут: потребовал бы ретраев 500 в
   Nginx/приложении и размыл бы доказательство самого отказа.

## Что отдано строителю

- Точные версии образов haproxy/nginx, тексты конфигов и log_format.
- Числа: интервалы health-check, таймауты, retries, масштаб app, длительности фаз.
- Имена сервисов/контейнеров/volumes и application_name реплик.
- Точные команды setup для существующего volume координатора.
- Формат CSV и ключи сводки `ft_load.py`.
- Структура отчёта — по образцу прошлых ДЗ.

## Сдача

- Ветка `hw-fault-tolerance`, исходники и compose в репозитории.
- Локальный запуск: `docker compose up -d --build` → Nginx `http://localhost:8080`,
  HAProxy stats `http://localhost:8404/stats`, масштабирование `--scale app=3`.
- Отчёт — `docs/reports/report_fault_tolerance.md`; инструкция — README.

## Уточнения после выполнения (rulings)

Исходные решения выше не переписываются; фактические уточнения по итогам
выполнения и финального ревью:

- `app` не публикует порты: единственный внешний вход — nginx `:8080`; внутри
  compose-сети app доступен как `app:8000` (публикация 8000/8004-8005 из
  ранней версии отменена).
- Nginx: `resolver 127.0.0.11`, `server app:8000 resolve`, `zone` для
  динамической группы; образ зафиксирован `nginx:1.27.5-alpine` — директива
  `resolve` требует 1.27.3+.
- HAProxy: `timeout connect 500ms`, `retries 3`, `option redispatch`,
  `inter 500ms fall 2 rise 2` у реплик; 5432/5433 — внутренние фронтенды,
  наружу только stats `:8404`.
- At-least-once для `POST /perf/write` и `POST /user/register`: повторы
  клиента могут дать дубль диагностической записи/регистрации, это допустимо.
- Вместо `kill -9 1` изнутри контейнера — `docker kill -s KILL <container>`
  с хоста: SIGKILL для PID 1 в его PID-namespace игнорируется.
- RPS-деградация 193 → 0 → 6 → 0 → 695 в окне kill реплики принята
  контроллером: кратковременная плата за health-check, `errors=0`.
- Детект HAProxy — 3.589 с; улучшение (`fall 1`, явный `timeout check`) —
  следующий шаг, вне рамок этого ДЗ.
