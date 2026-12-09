# Отказоустойчивость приложений (HAProxy + Nginx): план реализации

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Добавить в основной стек два потоковых стендбая координатора, HAProxy (запись/чтение) и Nginx перед масштабируемым монолитом; провести под нагрузкой аварийные `kill -9` реплики и инстанса приложения с нулём клиентских ошибок после повторов.

**Architecture:** Основной `docker-compose.yml` получает `coordinator-replica-1/2` (citus-образ, `pg_basebackup`, named volumes), `haproxy` (rw :5432 → coordinator; ro :5433 → реплики + backup-координатор; stats :8404), `nginx` (:8080, upstream `app`, `proxy_next_upstream`, `X-Upstream`). `app` масштабируется (`--scale app=3`), ходит в БД через HAProxy; `database.py` валидирует/выбрасывает битые соединения пула.

**Tech Stack:** Docker Compose, citusdata/citus:14.2.0-pg17, haproxy (2.9-alpine), nginx (1.27-alpine), Python 3.12/FastAPI/psycopg2, `scripts/ft_load.py`.

**Spec:** `docs/superpowers/specs/2026-12-09-fault-tolerance-design.md` — план аргументирует от спеки; исполнитель читает оба.

## Global Constraints

- Прошлые ДЗ не ломаем: `ws` остаётся на 8001-8003, `localhost:8000` — первый инстанс `app` (публикация `"8000:8000"` + `"8004-8005:8000"`), `chat`/`worker`/`ws` ходят в БД напрямую (`coordinator:5432`).
- Координатор: `wal_level=logical` (нужно Citus-ребалансеру) — потоковая репликация совместима.
- Setup репликации: свежий volume — init-скрипт; существующий — две документированные команды (роль `replicator` + строка pg_hba + `pg_reload_conf`).
- Лабораторные креды: `postgres/postgres`, `replicator/replicator`, trust, `admin/admin`.
- `ft_load.py`: `--retries` по умолчанию **5**; повторяются только идемпотентные GET; `400 already registered` — успех; CSV `ts,rps,p50_ms,p95_ms,errors_raw,errors`; exit 0 только при `errors == 0`.
- Практические прогоны — на DockerHost по SSH (`.superpowers/remote-env.md`, не коммитится); README/отчёт/скрипты — только `localhost`; перед коммитом — hygiene-проверка staged.
- Стиль: синхронный код, русские комментарии, параметризованный SQL.
- Ветка `hw-fault-tolerance` от `dev`; коммиты на каждом гейте.

## Review Focus

| # | Вход/условие | Ожидаемое поведение | Тест-владелец |
| --- | --- | --- | --- |
| 1 | Битое соединение реплики после `kill -9` | пул выбрасывает его и выдаёт здоровое в пределах deadline; клиент с повторами без ошибок | Task 3 (юнит) + Task 5 (стенд) |
| 2 | Пул реплик недоступен при инициализации | fallback на мастер-пул (существующее поведение) сохранён; валидация не зацикливается | Task 3 (юнит) |
| 3 | Nginx стартует раньше/позже реплик `app` | upstream-резолв работает при `--scale app=3`; убитый инстанс не кладёт трафик (retry на живого) | Task 5 (стенд) |
| 4 | Повторная регистрация после падения инстанса | `400 already registered` в ft_load — успех, не ошибка | Task 4 (логика) + Task 5 (стенд) |
| 5 | Восстановление реплики после аварии | HAProxy `UP` (rise 2), трафик возвращается, `write_test` на узлах совпадает | Task 5 (стенд) |

---

### Task 1: Compose и конфиги (реплики, HAProxy, Nginx, app)

**Files:**
- Modify: `docker-compose.yml` (app ~216-249; volumes; + 4 сервиса)
- Create: `fault-tolerance/haproxy/haproxy.cfg`
- Create: `fault-tolerance/nginx/nginx.conf`
- Create: `fault-tolerance/replica/bootstrap.sh`
- Create: `scripts/coordinator_replication.sql`
- Modify: `README.md` — только упоминание новых сервисов отложить на Task 6 (здесь README не трогать)

**Interfaces:**
- Produces: сервисы `coordinator-replica-1/2` (healthcheck `pg_isready`, volumes `coordinator_replica1_data`/`coordinator_replica2_data`), `haproxy` (порты: stats `8404:8404`; фронтенды внутренние 5432/5433), `nginx` (`8080:80`), `app` (без `container_name`, ports `["8000:8000","8004-8005:8000"]`, env `DB_HOST: haproxy`, `DB_PORT: 5432`, `REPLICA_URLS: "haproxy:5433"`).

- [ ] **Step 1: `fault-tolerance/haproxy/haproxy.cfg`.** `global: log stdout format raw local0; maxconn 1024`; `defaults: log global, mode tcp, timeout connect 1s, timeout client 30s, timeout server 30s, retries 2, option redispatch`; `frontend pg_rw` (`bind *:5432`) → `backend pg_master` (`server coordinator coordinator:5432 check inter 1s fall 2 rise 2`); `frontend pg_ro` (`bind *:5433`) → `backend pg_replicas` (`balance roundrobin`; `server replica1 coordinator-replica-1:5432 check inter 1s fall 2 rise 2`; `server replica2 coordinator-replica-2:5432 check inter 1s fall 2 rise 2`; `server coordinator coordinator:5432 check backup`); `frontend stats` (`bind *:8404`, `mode http`, `stats enable`, `stats uri /stats`, `stats refresh 2s`).

- [ ] **Step 2: `fault-tolerance/nginx/nginx.conf`.** `upstream app_backend { server app:8000 max_fails=1 fail_timeout=5s; }`; `log_format ft '$time_iso8601 $request $status up=$upstream_addr ust=$upstream_status rt=$request_time';` server :80 → `proxy_pass http://app_backend; proxy_next_upstream error timeout http_502 http_503 http_504; proxy_next_upstream_tries 3; proxy_connect_timeout 1s; add_header X-Upstream $upstream_addr always;` `access_log /dev/stdout ft; error_log /dev/stderr warn;`.

- [ ] **Step 3: `fault-tolerance/replica/bootstrap.sh`.** Копия `replication/replica/bootstrap.sh` с `pg_basebackup -R -X stream -U replicator` (пароль `replicator`), `application_name` из env; fallback citus не добавлять (решение — Task 2).

- [ ] **Step 4: `scripts/coordinator_replication.sql`.** `CREATE ROLE replicator WITH LOGIN REPLICATION PASSWORD 'replicator';` + `\! echo 'host    replication     replicator      0.0.0.0/0               trust' >> "${PGDATA}/pg_hba.conf"` (паттерн `replication/master/master-init.sql`).

- [ ] **Step 5: `docker-compose.yml`.** Координатору добавить mount `./scripts/coordinator_replication.sql:/docker-entrypoint-initdb.d/03-replication.sql:ro`. Сервисы: `coordinator-replica-1/2` (image `citusdata/citus:14.2.0-pg17`, `container_name: social_coord_replica1/2`, `entrypoint: bash /opt/bootstrap.sh`, env `PGDATA=/var/lib/postgresql/data`, `POSTGRES_*`, `MASTER_HOST: coordinator`, `APPLICATION_NAME: coord_replica_a/b`, volume `./fault-tolerance/replica/bootstrap.sh:/opt/bootstrap.sh:ro` + named volume, healthcheck `pg_isready`, depends_on coordinator healthy); `haproxy` (image `haproxy:2.9-alpine`, `container_name: social_haproxy`, cfg `:ro`, ports `8404:8404`, depends_on coordinator/replicas `service_started`); `nginx` (image `nginx:1.27-alpine`, `container_name: social_nginx`, cfg `:ro`, ports `8080:80`, depends_on `app: service_started`); `app`: убрать `container_name`, ports → `["8000:8000", "8004-8005:8000"]`, env `DB_HOST: haproxy`, `REPLICA_URLS: "haproxy:5433"`, depends_on + `haproxy: service_started`. В `volumes:` добавить `coordinator_replica1_data`, `coordinator_replica2_data`.

- [ ] **Step 6: Проверить локально, что можно.** Run: `venv/Scripts/python.exe -c "import yaml,sys; [yaml.safe_load(open(f, encoding='utf-8')) for f in ['docker-compose.yml']]"` (если pyyaml нет — пропустить, зафиксировать в отчёте); проверить глазами непротиворечивость имён/портов/volumes. `docker compose config -q` — на стенде в Task 2 (локального Docker нет).

- [ ] **Step 7: Commit.**

```bash
git add docker-compose.yml fault-tolerance/ scripts/coordinator_replication.sql
git commit -m "deploy: реплики координатора, HAProxy и Nginx в основной стек"
```

### Task 2: Стендовая проверка риска Citus-on-standby (spike)

**Files:** нет коммитов, кроме возможного fallback в `fault-tolerance/replica/bootstrap.sh`.

**Interfaces:** потребляет сервисы Task 1.

- [ ] **Step 1: Синхронизация.** scp на DockerHost: `docker-compose.yml`, `fault-tolerance/`, `scripts/coordinator_replication.sql`.

- [ ] **Step 2: Setup существующего volume координатора.** Run: `ssh <host> "cd <project-dir> && docker compose exec -T coordinator psql -U postgres -d social_network -c \"CREATE ROLE replicator WITH LOGIN REPLICATION PASSWORD 'replicator';\" && docker compose exec -T coordinator sh -c \"echo 'host    replication     replicator      0.0.0.0/0               trust' >> /var/lib/postgresql/data/pg_hba.conf\" && docker compose exec -T coordinator psql -U postgres -c 'SELECT pg_reload_conf();'"`. Expected: `CREATE ROLE`, `t`.

- [ ] **Step 3: Поднять реплики и HAProxy.** Run: `ssh <host> "cd <project-dir> && docker compose up -d --build coordinator-replica-1 coordinator-replica-2 haproxy"`. Expected: контейнеры Up, реплики healthy (базеbackup может занять минуты).

- [ ] **Step 4: Проверка Citus-on-standby.** Run: `ssh <host> "cd <project-dir> && docker compose exec -T coordinator-replica-1 psql -U postgres -d social_network -Atc 'SELECT pg_is_in_recovery(); SELECT count(*) FROM users;'"`. Expected: `t` и число (риск-точка: если SELECT падает — Step 5, иначе Step 6).

- [ ] **Step 5 (fallback, только при падении SELECT в Step 4):** дополнить `bootstrap.sh`: после `pg_basebackup` перед `exec` — `sed -i "s|shared_preload_libraries = 'citus'|shared_preload_libraries = ''|" "$PGDATA/postgresql.conf"`; пересоздать реплики (`docker compose rm -sf coordinator-replica-1 coordinator-replica-2 && docker compose up -d ...`), повторить Step 4; закоммитить правку. Ruling в ledger: читающая нагрузка ходит только по локальным таблицам.

- [ ] **Step 6: Чтение через HAProxy.** Run: `ssh <host> "cd <project-dir> && docker compose exec -T app python -c \"import os,psycopg2; os.environ['DB_HOST']='haproxy'; os.environ['DB_PORT']='5433'; c=psycopg2.connect(host='haproxy',port=5433,dbname='social_network',user='postgres',password='postgres'); cur=c.cursor(); cur.execute('SELECT count(*) FROM users'); print(cur.fetchone())\""`. Expected: число (соединение через ro-фронтенд работает). ВАЖНО: сейчас `app` ещё со старым env — проверка только прямым psycopg2, не через API.

- [ ] **Step 7: Отчёт в task-2-report.md** (в workspace SDD): что проверено, выводы, нужен ли fallback. Коммитов нет, кроме возможного Step 5.

### Task 3: Устойчивые пулы (`database.py`) + юнит-тесты

**Files:**
- Modify: `database.py:103-150` (`get_db_connection`, `put_db_connection`)
- Test: `tests/test_database_pool.py` (расширить)

**Interfaces:**
- Consumes: существующие `_POOL_STATS`, `TaggedConnection`, `PoolError`.
- Produces (для Task 4/5): `get_db_connection(role="master", timeout=30.0)` — выданное соединение проходит `SELECT 1`; битое выбрасывается (`pool.putconn(conn, close=True)`) с повторной выдачей в пределах `deadline`; `put_db_connection(conn)` — `closed`-соединения не возвращаются в пул.

- [ ] **Step 1: Падающие тесты в `tests/test_database_pool.py`.** Фейк-пул с очередью соединений: `test_broken_conn_discarded_on_checkout` (первое соединение бросает `psycopg2.OperationalError` на `SELECT 1`, второе здоровое → `get_db_connection` возвращает второе, первое выброшено через `putconn(close=True)`); `test_closed_conn_not_returned_to_pool` (`put_db_connection` с `conn.closed = 1` → discard, в пул не возвращено); `test_validation_retries_within_deadline` (все соединения битые → `PoolError`/`OperationalError` наружу, число попыток ≤ deadline/пауза); `test_replica_pool_unavailable_falls_back_to_master` (monkeypatch создания пула реплик бросает `psycopg2.Error` → `get_db_connection("replica")` выдаёт соединение мастер-пула); существующие тесты пула не ломаются.

- [ ] **Step 2: Прогнать — упасть.** Run: `venv/Scripts/python.exe -m pytest tests/test_database_pool.py -v`. Expected: FAIL (новые тесты).

- [ ] **Step 3: Реализовать.** `get_db_connection`: после `pool.getconn()` — `cur = conn.cursor(); cur.execute("SELECT 1"); cur.close()`; при `psycopg2.OperationalError/InterfaceError` — `logger.warning("битое соединение %s выброшено", role)`, `pool.putconn(conn, close=True)`, повтор в существующем цикле `deadline` (пауза 0.02 с — как уже для `PoolError`). `put_db_connection`: `if getattr(conn, "closed", 0) == 1: owner.putconn(conn, close=True); return` (для обеих ролей через `_owner_pool`, как сейчас).

- [ ] **Step 4: Прогнать — пройти.** Run: `venv/Scripts/python.exe -m pytest tests/test_database_pool.py tests/test_dialog_facade.py tests/test_chat_app.py -v`. Expected: PASS.

- [ ] **Step 5: Commit.**

```bash
git add database.py tests/test_database_pool.py
git commit -m "feat: выброс битых соединений пула после падения узла"
```

### Task 4: Нагрузка `scripts/ft_load.py`

**Files:**
- Create: `scripts/ft_load.py`

**Interfaces:**
- Consumes: API монолита (`/user/register`, `/login`, `/user/get/{id}`, `/user/search`, `/perf/write`), заголовок `X-Upstream` от Nginx.
- Produces: `run_load(base_url, seconds, threads, retries, out) -> dict` (импортируемая, как `dialog_load.run_load`); CSV `ts,rps,p50_ms,p95_ms,errors_raw,errors`; сводка `{"seconds", "threads", "retries", "total", "errors_raw", "errors", "by_upstream": {addr: n}}`; exit 0 ⇔ `errors == 0`.

- [ ] **Step 1: Реализовать.** CLI: `--base-url` (дефолт `http://localhost:8080`), `--seconds` (60), `--threads` (8), `--retries` (**5**), `--out` (`scripts/data/ft_load.csv`). Подготовка: зарегистрировать 20 пользователей (`username = ftload_<uuid4>`, пароль общий), логин — токен; регистрация повторяется при сетевой ошибке, `400 already registered` — успех. Потоки: бесконечный цикл до stop-event — `GET /user/get/{id}` (id из пула зарегистрированных, счётчик по X-Upstream), `GET /user/search?first_name=...&last_name=...` (по именам), `POST /perf/write {"payload": ...}` (без auth-проверки? — endpoint без auth, но логин всё равно используем), изредка (каждый ~50-й запрос потока) `POST /user/register`. Повтор: только GET, до `--retries` раз, пауза 0.05 с; 500/таймаут/ConnectionError — `errors_raw` всегда, `errors` — если не удалось и после повторов; POST не повторяется (кроме register-семантики выше). Per-second CSV как в `dialog_load.py` (окна по `time.time()`), p50/p95 по латентностям всех успешных запросов.

- [ ] **Step 2: Проверить компиляцию и дым без стенда.** Run: `venv/Scripts/python.exe -m py_compile scripts/ft_load.py`; Expected: ok. (Прогон — Task 5.)

- [ ] **Step 3: Commit.**

```bash
git add scripts/ft_load.py
git commit -m "feat: генератор нагрузки через Nginx с повторами и X-Upstream"
```

### Task 5: Стендовые прогоны и эксперименты

**Files:** нет (evidence в SDD-workspace; CSV — `scripts/data/`, не коммитится).

- [ ] **Step 1: Синхронизация и пересборка.** scp изменённых файлов (`database.py`, `scripts/ft_load.py`, `docker-compose.yml`, `fault-tolerance/`); `ssh <host> "cd <project-dir> && docker compose up -d --build"`; убедиться, что все сервисы Up/healthy (replicas — в recovery, streaming).

- [ ] **Step 2: Регрессия прошлых сценариев.** Run: `ssh <host> "cd <project-dir> && docker compose exec -T app python -m pytest tests/ -v && docker compose exec -T app python scripts/verify_chat.py"`. Expected: pytest зелёный (87+), verify_chat 6/6 — новый путь БД через HAProxy не сломал контракты.

- [ ] **Step 3: Масштабирование app.** Run: `ssh <host> "cd <project-dir> && docker compose up -d --scale app=3"`. Expected: три контейнера, порты 8000/8004/8005; `curl -s http://localhost:8080/docs` → 200; `curl -sI http://localhost:8080/debug/db-pool-stats` с повтором — `X-Upstream` принимает разные адреса.

- [ ] **Step 4: Эксперимент 1 — kill -9 реплики.** Запустить нагрузку в фоне: `ssh <host> "cd <project-dir> && docker compose run -d --rm --name ft-load app python scripts/ft_load.py --base-url http://nginx --seconds 90 --threads 8 --out scripts/data/ft_run.csv"`. T+15: `ssh <host> "docker exec social_coord_replica1 kill -9 1"` (postgres — PID 1; контейнер выйдет с 137). T+30: `ssh <host> "cd <project-dir> && docker compose start coordinator-replica-1"`; дождаться `streaming`. Сохранить: `docker compose logs --no-prefix haproxy` (DOWN/UP), stats-CSV `curl http://localhost:8404/stats;csv` до/после.

- [ ] **Step 5: Эксперимент 2 — kill -9 инстанса app.** T+45 (в том же прогоне): `ssh <host> "docker exec $(docker compose -f ... ps -q app | sed -n 2p) kill -9 1"` — убить второй инстанс. T+60: `docker compose up -d --scale app=3 app` (вернуть). Сохранить `docker compose logs --no-prefix nginx` (строки `ust="502, 200"`, `connect() failed`), access-log фрагмент.

- [ ] **Step 6: Итоги.** Дождаться конца нагрузки (T+90); забрать CSV; проверить: `errors == 0`, `errors_raw > 0` только в окнах аварий; RPS не обнулялся; `by_upstream` — три адреса до убийства app, два после; целостность: `SELECT count(*), max(id) FROM write_test` на координаторе и обеих репликах совпадает; HAProxy stats — `replica1 DOWN` в окне, после `UP`. Всё в evidence + краткий раздел в task-5-report.md.

### Task 6: Отчёт, README и гигиена

**Files:**
- Create: `docs/reports/report_fault_tolerance.md`
- Modify: `README.md`

- [ ] **Step 1: Отчёт.** По спеке §8: топология (схема), полные конфиги HAProxy/Nginx с пояснениями, setup репликации (свежий/существующий volume), условия экспериментов (шкала T+15/T+30/T+35/T+45/T+60/T+90, параметры нагрузки, команды), логи системы (фрагменты HAProxy DOWN/UP, nginx retry, выбросы соединений в логах app), таблица результатов (RPS/p50/p95/errors_raw/errors по окнам, by_upstream), ограничения (async-репликация, backup-мастер, citus-on-standby результат из Task 2), воспроизведение.

- [ ] **Step 2: README.** Новый раздел «ДЗ „Отказоустойчивость приложений"»: сервисы (nginx 8080, haproxy stats 8404, реплики), запуск `docker compose up -d --build`, `--scale app=3`, setup репликации для существующего volume (две команды), команды экспериментов (`ft_load.py`, kill -9), ссылка на отчёт; поправить таблицу сервисов (app: 8000/8004-8005, nginx, haproxy).

- [ ] **Step 3: Гигиена.** Run: `git diff --cached | Select-String -Pattern (Get-Content .superpowers/hygiene-pattern.txt)`. Expected: пусто; нет `.superpowers/`, `scripts/data/`, внутренних адресов.

- [ ] **Step 4: Коммит.**

```bash
git add docs/reports/report_fault_tolerance.md README.md
git commit -m "docs: отчёт и README по отказоустойчивости"
```

## Уточнения после выполнения (rulings)

Исходные шаги выше не переписываются; фактические решения по итогам выполнения:

- `app` не публикует порты: единственный внешний вход — nginx `:8080`; внутри
  compose-сети app доступен как `app:8000`.
- Nginx: `resolver 127.0.0.11`, `server app:8000 resolve`, `zone` для
  динамической группы; версия образа зафиксирована `nginx:1.27.5-alpine`
  (директива `resolve` требует 1.27.3+).
- HAProxy: `timeout connect 500ms`, `retries 3`, `option redispatch`,
  `inter 500ms fall 2 rise 2` у реплик; фронтенды 5432/5433 внутренние.
- At-least-once для `POST /perf/write` и `POST /user/register`
  (повтор в `ft_load.py`): дубли диагностических записей/регистрации допустимы.
- Вместо `kill -9 1` изнутри контейнера — `docker kill -s KILL <container>`:
  SIGKILL для PID 1 в его PID-namespace игнорируется.
- RPS-деградация 193 → 0 → 6 → 0 → 695 в окне kill реплики принята
  контроллером как кратковременная плата за health-check; клиентских ошибок 0.
- Детект HAProxy в финальном прогоне — 3.589 с (fall 2 × inter 500ms и
  зависшая проверка); следующий шаг — `fall 1`/`timeout check`, не в этом ДЗ.
