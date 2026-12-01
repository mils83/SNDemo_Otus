# ДЗ №9 «Репликация» — план реализации

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Настроить master + 2 streaming-реплики PostgreSQL 18, развести чтение/запись в FastAPI-бекенде, провести замеры чтения до/после, кворумную синхронную репликацию, эксперимент kill-master → ручной промоушен → проверка потерь транзакций; отчёт.

**Architecture:** Кластер в `docker-compose.replication.yml` (мастер 5432, реплики 5433/5434, реплики инициализируются `pg_basebackup -R`). Роутинг без ORM: два пула в `database.py`, `get_db_connection("master"|"replica")`. Нагрузка — расширение существующих asyncio/httpx-скриптов.

**Tech Stack:** Python 3.10+, FastAPI, psycopg2 (без ORM, ThreadedConnectionPool), docker-compose, postgres:18, httpx.

**Spec:** `docs/superpowers/specs/2026-11-03-replication-design.md` (план аргументируется от спецификации, исполнитель читает оба документа).

## Global Constraints

> **Поправка от 03.11.2026 (окружение, согласована с заказчиком):** Docker на Windows-хосте недоступен (конфликт Docker Desktop с VMWare). Весь docker-контур (Tasks 3–9) выполняется на удалённом Docker-хосте `<REMOTE_HOST>` (Ubuntu 26.04.1) по SSH:
> - исходники синхронизируются на хост (scp/rsync в оговорённый каталог), docker compose запускается там же (bind-монты резолвятся на стороне демона);
> - управляющие команды — ssh-обёртка `scripts/docker-remote.ps1` (путь проекта на хосте — константа скрипта);
> - бекенд и нагрузочные скрипты остаются на Windows; env `DB_HOST=<REMOTE_HOST>`, `DB_PORT=5432`, `REPLICA_URLS=<REMOTE_HOST>:5433,<REMOTE_HOST>:5434`;
> - docker-compose-файлы появляются в репозитории как раньше и остаются сдачей ДЗ.
> - Все проверки `docker exec` заменяются на `ssh … docker exec …`; «kill» мастера — `docker kill` по SSH.

- Хост Windows 11; все команды — `shell` (pwsh) на хосте + `docker exec` внутри контейнеров.
- Образ БД: `postgres:18`. Порты: мастер `5432`, реплика-1 `5433`, реплика-2 `5434`.
- Кворум: `synchronous_standby_names = 'FIRST 1 (replica_a, replica_b)'` — БУКВАЛЬНО (не `ANY 1`).
- `application_name` реплик: `replica_a` (5433) и `replica_b` (5434).
- Замеры чтения — только с применёнными индексами ДЗ №6 (`scripts/create_indexes.sql`), на датасете `scripts/generate_data.py` (1 000 000 строк).
- Существующие контракты endpoints и auth (`/register`, `/login`, `/user/get/{id}`, `/user/search`) не меняются.
- Одиночный режим старых ДЗ (`docker-compose.yml`, порт 5432) остаётся рабочим; backend по умолчанию (без новых env) работает как раньше.
- Скрипты `.sh` внутри контейнеров — только LF (Windows-хост! см. Review Focus).
- В проекте нет pytest: верификация — команды с ожидаемым выводом (`docker exec psql`, прогоны скриптов, curl/httpx).

## Review Focus (пять мест, где скорее всего укусит)

1. **Параметры поиска.** `scripts/load_test.py` шлёт `first_prefix`/`last_prefix`, а `main.py` ждёт `first_name`/`last_name` — это существующий баг, фиксируется в Задаче 1. Проверка: прогон `load_test.py` без 4xx (шаги Задачи 1).
2. **Stale read после записи.** `register` → мгновенно `GET /user/get/{id}` на реплике может отдать 404 (replication lag). Ожидаемое поведение: чтение своего профиля с паузой ≥ 1 c; в отчёте stale reads задокументированы. Проверка: шаги Задачи 4.
3. **CRLF в `.sh`.** `bootstrap.sh` рано или поздно попадёт в контейнер с CRLF → `no such file or directory`. Проверка: `grep -c $'\r'` == 0 и `bash -n` в контейнере (Задача 3).
4. **Идемпотентность бутстрапа реплики.** Перезапуск контейнера реплики без пустого PGDATA не должен снова запускать `pg_basebackup` (иначе переподключение слейва и повторный `docker compose up` ломают кластер). Проверка: рестарт реплики → снова `streaming` без пересоздания (Задача 3).
5. **Висящие коммиты после промоушена.** Промоушенный узел наследует `synchronous_standby_names`; пока второй слейв не переподключился, все коммиты на новом мастере подвисают. Проверка: шаги фейловера в Задаче 8 — переподключение слейва сразу после промоушена, финальный `sync_state = 'quorum'`.

---

### Task 1: Смешанная read-нагрузка в `scripts/load_test.py`

**Files:**
- Modify: `scripts/load_test.py` (worker, CLI args)
- Test: прогон против одиночной БД `docker-compose.yml`

**Interfaces:**
- Consumes: существующие endpoints `/login`, `/user/register`, `/user/get/{id}`, `/user/search`.
- Produces: CLI `python scripts/load_test.py --concurrency N --duration S --warmup S --tag T --phase before|after --all --mix 0.3 --out CSV`; CSV-строки с полями `scenario, phase, concurrency, duration_s, requests, errors, rps, avg_ms, p50_ms, p95_ms, p99_ms, max_ms` (текущий формат сохранён).

- [ ] **Step 1: Починить параметры поиска.** В `worker()` заменить `params={"first_prefix": fp, "last_prefix": lp, ...}` на `params={"first_name": fp, "last_name": lp, "limit": LIMIT}` (источник правды — `main.py:126`, параметры `first_name`/`last_name`).
- [ ] **Step 2: Смешанная нагрузка.** В `worker()` добавить выбор сценария: `rnd.random() < args_mix → GET /user/get/{id}` (id — `rnd.randrange(1, 1_000_000)`; 404 не считать ошибкой чтения отсутствующего id — считать успешным откликом) иначе существующий `/user/search`. `--mix` — доля `get` (default `0.3`); пробросить через `run()`/`main()` в `worker`.
- [ ] **Step 3: Прогон.**

Run: `docker-compose up -d` (одиночная БД), `python main.py` (отдельно), затем
`python scripts/load_test.py --concurrency 10 --duration 10 --warmup 3 --mix 0.3 --phase before --tag smoke`
Expected: в выводе `err=0` (или близко к 0), no `HTTP 422`; CSV создан.

- [ ] **Step 4: Analysis.** Убедиться, что latency `/user/get` на чистом скелете (без индексов тут значения не имеет — get по PK). Если в прогоне видны 4xx/422 — вернуться к Step 1.
- [ ] **Step 5: Commit**

```bash
git add scripts/load_test.py
git commit -m "perf: смешанная read-нагрузка (get+search) в load_test, фикс параметров поиска"
```

### Task 2: Базовые замеры (`before`) на одиночном узле

**Files:**
- Create: каталог `docs/reports/replication/` + `docs/reports/replication/readload_*.csv`
- Test: фактический CSV с числами

**Interfaces:**
- Consumes: `scripts/generate_data.py`, `scripts/create_indexes.sql`, CLI Task 1.
- Produces: `docs/reports/replication/readload_before.csv` —Queryable для Задачи 5.

- [ ] **Step 1: Данные и индексы.** Подготовить одиночную БД:

```bash
# в новой чистой БД (docker-compose с одиночным db, контейнер social_db):
python scripts/generate_data.py
# индексы ДЗ №6:
docker exec -i social_db psql -U postgres -d social_network -Atf - < scripts/create_indexes.sql
```

Expected: `generate_data.py` отчитался о 1 000 000 строк; индексы созданы (`CREATE INDEX`).

- [ ] **Step 2: Нагрузка.**

Run: `python scripts/load_test.py --all --duration 15 --warmup 5 --mix 0.3 --phase before --tag repl --out docs/reports/replication/readload_before.csv`
Expected: CSV с 4 строками (concurrency 1/10/100/1000), `errors == 0`.

- [ ] **Step 3: Commit**

```bash
git add docs/reports/replication/readload_before.csv
git commit -m "per(ДЗ9): базовые замеры чтения на одиночном узле (before)"
```

### Task 3: Кластер master + 2 streaming-реплики

**Files:**
- Create: `replication/master/master-init.sql`
- Create: `replication/replica/bootstrap.sh`
- Create: `docker-compose.replication.yml`
- Create: `docker-compose.failover.yml`
- Test: `pg_stat_replication`, `pg_is_in_recovery`, рестарт реплики

**Interfaces:**
- Produces (для Задач 4–8): сервисы `db-master` (порт 5432, container `social_master`), `db-replica-1` (5433, `social_replica1`), `db-replica-2` (5434, `social_replica2`); пользователь `replicator`; env-переменные бутстрапа: `MASTER_HOST` (по умолчанию `db-master`), `APPLICATION_NAME` (`replica_a`/`replica_b`).

- [ ] **Step 1: `replication/master/master-init.sql`.** Содержимое: `CREATE ROLE replicator WITH LOGIN REPLICATION PASSWORD 'replicator';` (запускается docker-entrypoint в момент инициализации мастера).

- [ ] **Step 2: `replication/replica/bootstrap.sh`.** Алгоритм:
  ```bash
  if [ ! -s "$PGDATA/PG_VERSION" ]; then
    until pg_isready -h "$MASTER_HOST" -U postgres; do sleep 1; done
    pg_basebackup -R -X stream -P -v -U replicator -D "$PGDATA" -h "$MASTER_HOST"
    # -R дописал primary_conninfo БЕЗ application_name — последняя строка в .auto.conf выигрывает:
    sed -i "s/^primary_conninfo = .*/primary_conninfo = 'host=$MASTER_HOST user=replicator application_name=$APPLICATION_NAME'/" "$PGDATA/postgresql.auto.conf"
  fi
  exec /usr/local/bin/docker-entrypoint.sh postgres
  ```
  только `LF` (см. Review Focus).

- [ ] **Step 3: `docker-compose.replication.yml`.** Сервисы:
  - `db-master`: env `POSTGRES_HOST_AUTH_METHOD: trust` (лабораторная настройка, отметить в README), command `postgres -c 'max_wal_size=2GB'`; том `./replication/master/master-init.sql:/docker-entrypoint-initdb.d/init.sql` (+ базовый `init.sql` проекта для таблицы `users`/`write_test`: смонтировать `./init.sql` рядом), ports `5432:5432`.
  - `db-replica-1/2`: тот же образ; env `PGDATA=/var/lib/postgresql/data`, `MASTER_HOST=db-master`, `APPLICATION_NAME=replica_a` (соотв. `replica_b`); entrypoint — bash `bootstrap.sh`; ports `5433:5432` (`5434:5432`).
- [ ] **Step 4: `docker-compose.failover.yml`.** Оверрайд для переподключения второго слейва после промоушена: сервис `db-replica-2` c env `MASTER_HOST: db-replica-1` (bootstrap начнёт из нового хозяина).

- [ ] **Step 5: Проверка кластера.**

```bash
docker compose -f docker-compose.replication.yml up -d
docker exec social_master psql -U postgres -Atc "SELECT application_name, state, sync_state FROM pg_stat_replication;"
docker exec social_replica1 psql -U postgres -Atc "SELECT pg_is_in_recovery();"
```

Expected: на мастере 2 строки с `state = streaming` и `sync_state = async`; `pg_is_in_recovery()` = `t` на обеих репликах.

- [ ] **Step 6: Идемпотентность бутстрапа.** `docker compose -f docker-compose.replication.yml restart db-replica-1`, подождать ~10 c, снова `pg_stat_replication`. Expected: `replica_a` снова `streaming`, сервиса `db-replica-1` не пересоздавался.

- [ ] **Step 7: Commit**

```bash
git add replication docker-compose.replication.yml docker-compose.failover.yml
git commit -m "feat(ДЗ9): master+2 реплики со streaming-репликацией в docker-compose"
```

### Task 4: Роутинг чтение/запись в бекенде

**Files:**
- Modify: `database.py` (два пула, счётчики, роль)
- Modify: `main.py` (`get_user`, `search_users` → replica; новый `POST /perf/write`)
- Modify: `init.sql` (таблица `write_test`)
- Test: прогон бекенда с кластером с счётчиками

**Interfaces:**
- Consumes: Task 3 (порты 5432/5433/5434).
- Produces:
  - `get_db_connection(role: str = "master", timeout: float = 30.0)`, `put_db_connection(conn)` — обратно совместим (старые вызовы без роли падают в master); env `DB_HOST/DB_PORT/...` — мастер, `REPLICA_URLS` — запятая-разделённый список `host:port` (default `localhost:5433,localhost:5434`).
  - `GET /debug/db-pool-stats` → `{"master": int, "replicas": int}` — счётчики выданных соединений.
  - `POST /perf/write`, body `{"payload": str}` (без auth), status 201 → `{"id": int}`; таблица `write_test (id bigserial PK, payload text, created_at timestamptz NOT NULL DEFAULT now())`.

- [ ] **Step 1: `database.py`.** Ключевые решения:
  - Два независимых `ThreadedConnectionPool`: мастер (existing env) и пул реплик.
  - `get_db_connection(role="master")`: для роль `replica` — round-robin по `REPLICA_URLS` (itertools.cycle, если список пуст/парсинг сломан — fallback на master-пул); на выданном соединенииsetattr `conn._pool_role = role`.
  - `put_db_connection(conn)`: возвращ决定 по `conn._pool_role` (default `master`).
  - Модуль-счётчик `_POOL_STATS = {"master": 0, "replicas": 0}` инкремент в `get_db_connection`.

- [ ] **Step 2: `main.py`.** В `get_user` и `search_users`: `get_db_connection("replica")`. Новый endpoint:

```python
class PerfWrite(BaseModel):
    payload: str

@app.post("/perf/write", status_code=201)
def perf_write(body: PerfWrite):
    # INSERT INTO write_test (payload) VALUES (%s) RETURNING id
    # → {"id": returned_id}   (мастер, писать write_test)
```

  Таблица `write_test` добавить в конец `init.sql` (`CREATE TABLE IF NOT EXISTS`).

- [ ] **Step 3: `/debug/db-pool-stats`.** Endpoint `GET /debug/db-pool-stats` → dict-клон `_POOL_STATS` (защита от конкурентного изменения — вернуть копию).

- [ ] **Step 4: Проверка.** Бекенд на кластере (мастер 5432 как дефолт):

```bash
# docker compose -f docker-compose.replication.yml up -d
python main.py
# curl-последовательность (или httpx-скприпт):
# POST /user/register → 201 (мастер) ; GET /debug/db-pool-stats → master: увеличился, replicas: 0
# GET /user/get/{id} → 200 со свежезарегистрированного пользователя — может 404 из-за lag (Review Focus), при паузе 1 с ≥ 200; replicas: увеличился
# POST /perf/write {"payload": "x"} → 201 {"id": 1}
```

Expected: счётчики master/replicas растут раздельно; `POST /perf/write` пишет на мастер (проверка: docker exec на мастер — `SELECT count(*) FROM write_test` = 1).

- [ ] **Step 5: Commit**

```bash
git add database.py main.py init.sql
git commit -m "feat(ДЗ9): роутинг чтение→реплики/запись→мастер + /perf/write + счётчики пулов"
```

### Task 5: Замеры `after` и сравнение

**Files:**
- Create: `docs/reports/replication/readload_after.csv`
- Create: `docs/reports/report_replication.md` (скелет отчёта с секцией сравнения)
- Test: числа в отчёте

**Interfaces:**
- Consumes: Task 1 CLI, Task 2 CSV, Task 4 кластер.
- Produces: сравнительная таблица в отчёте.

- [ ] **Step 1: Данные на кластере.** На мастере кластера: `python scripts/generate_data.py` (env `DB_HOST=localhost DB_PORT=5432`) + `scripts/create_indexes.sql`.

- [ ] **Step 2: Прогон.**

Run: `python scripts/load_test.py --all --duration 15 --warmup 5 --mix 0.3 --phase after --tag repl --out docs/reports/replication/readload_after.csv`
Then `curl http://localhost:8000/debug/db-pool-stats` → `replicas` >> `master` (основний offload у реплик).

- [ ] **Step 3: Сравнение.** В `docs/reports/report_replication.md` — таблица сравнения (before/after по каждому concurrency: rps, p50, p95, p99); вывод: чтение ушло на реплики, пропуская мастер.

- [ ] **Step 4: Commit**

```bash
git add docs/reports/replication/readload_after.csv docs/reports/report_replication.md
git commit -m "report(ДЗ9): замеры чтения на кластере (after) + сравнение"
```

### Task 6: Кворумная синхронная репликация

**Files:**
- Create: `replication/enable_quorum.sql`
- Modify: `docs/reports/report_replication.md`
- Test: `sync_state = 'quorum'`

**Interfaces:**
- Produces: scripts sequence, включаемый в безразличный кворум.

- [ ] **Step 1: Файл.** `replication/enable_quorum.sql`:

```sql
ALTER SYSTEM SET synchronous_standby_names = 'FIRST 1 (replica_a, replica_b)';
SELECT pg_reload_conf();
```

  (`synchronous_commit` по умолчанию `on` — верифицировать `SHOW synchronous_commit;`).

- [ ] **Step 2: Применение и проверка.**

```bash
docker exec -i social_master psql -U postgres -d social_network -Atf - < replication/enable_quorum.sql
docker exec social_master psql -U postgres -Atc "SELECT application_name, state, sync_state FROM pg_stat_replication;"
```

Expected: хоть обна реплика имеет `sync_state = 'quorum'` (и state=streaming); вторая — `candidate`.

- [ ] **Step 3: Commit**

```bash
git add replication/enable_quorum.sql
git commit -m "feat(ДЗ9): кворумная синхронная репликация FIRST 1"
```

### Task 7: Клиент записи + проверка потерь

**Files:**
- Create: `scripts/write_load.py`
- Create: `scripts/verify_loss.py`
- Test: прогон против кластера

**Interfaces:**
- Consumes: `POST /perf/write` (Task 4).
- Produces:
  - CLI `python scripts/write_load.py --concurrency 20 --duration 60 --out CSV` — CSV-столбцы `ts_iso, id, status`; успех = HTTP 201; в конце консоль: `confirmed = N` (число успешных ответов).
  - CLI `python scripts/verify_loss.py --csv <path>` — читает CSV, пулится на текущего мастера (env `DB_PORT`, default 5432), выводит `lost = M` (ids из CSV, отсутствующих в `write_test`) и `db_count` (`SELECT count(*) FROM write_test`).

- [ ] **Step 1: `write_load.py`.** httpx.AsyncClient: worker-loop same shape as `load_test.py`; один POST на итерацию; success → `(ts, id)` в collect; failures → `(ts, None)` с выводом типа ошибки. В конце — записать только успешные строки.
- [ ] **Step 2: `verify_loss.py`.** Читает CSV-столбец `id`, вызывает `SELECT id FROM write_test WHERE id = ANY(%s)` батчами по 5000, печатает пропущенные id (или `lost = 0`).
- [ ] **Step 3: Smoke-прогон.**

Run: `python scripts/write_load.py --concurrency 5 --duration 10 --out docs/reports/replication/write_smoke.csv` (пока асинхронный кластер — sync ещё не включён или включен, оба варианта валидны).
Then: `python scripts/verify_loss.py --csv docs/reports/replication/write_smoke.csv`
Expected: `lost = 0`, `db_count == confirmed`.

- [ ] **Step 4: Commit**

```bash
git add scripts/write_load.py scripts/verify_loss.py
git commit -m "feat(ДЗ9): клиент нагрузки на запись + проверка потерь транзакций"
```

### Task 8: Эксперимент kill-мастера → промоушен → потери

**Files:**
- Create: `scripts/promote_replica.ps1`
- Create: `docs/reports/replication/write_fo.csv`, `docs/reports/replication/verified_after_fo.csv`
- Modify: `docs/reports/report_replication.md`, `README.md`
- Test: полный прогон эксперимента

**Interfaces:**
- Consumes: Task 6 (кворум), Task 7 (write_load/verify_loss), Task 3 (failover compose).
- Produces: экспериментальный протокол в README + результаты в отчёте.

- [ ] **Step 1: `scripts/promote_replica.ps1`.** PowerShell-скрипт:
  1. `docker exec social_replica1 psql -U postgres -Atc "SELECT pg_last_wal_replay_lsn();"` и same для `social_replica2`;
  2. сравнить LSN численно (сплит по `/`, hex → UInt64);
  3. бóльший LSN → выбрать контейнер `social_replica1|2`;
  4. `docker exec <container> psql -U postgres -c "SELECT pg_promote(wait_seconds := 60);"`;
  5. дождаться `SELECT pg_is_in_recovery();` = `f` на этом узле;
  6. вывести имя промоушенного контейнера и порт (5433 для replica1, 5434 для replica2).

- [ ] **Step 2: Прогон эксперимента (все шаги фиксируются в README).** Точная последовательность:
  1. Кластер живой + кворум включён (Task 6).
  2. `python scripts/write_load.py --concurrency 20 --duration 60 --out docs/reports/replication/write_fo.csv`
  3. через ~15 c: `docker compose -f docker-compose.replication.yml kill -s KILL db-master` (аналог kill -9);
  4. write_load продолжает до конца duration (фейлы записываются, успешные — в CSV);
  5. скрипт Step 1 (промоушен самого свежего слейва);
  6. переподключение второго слейва: `docker compose -f docker-compose.replication.yml -f docker-compose.failover.yml rm -sf db-replica-2 && docker compose -f docker-compose.replication.yml -f docker-compose.failover.yml up -d db-replica-2` (пустой PGDATA → новый basebackup с промоушенного узла);
  7. бекенд: перезапуск `python main.py` с env `DB_PORT=<порт нового мастера> REPLICA_URLS=<порт выжившей реплики>`; дождаться `sync_state = 'quorum'` на новом мастере (Review Focus: висящие коммиты);
  8. `python scripts/verify_loss.py --csv docs/reports/replication/write_fo.csv --dbport <порт нового мастера>`.

  Expected: у нового мастера `sync_state='quorum'` и второй слейв `streaming`; `verify_loss` → `lost = 0`; сумма подтверждённых коммитов (HTTP 201) равна `confirmed` у write_load.

- [ ] **Step 3: Отчёт.** В `report_replication.md`: хронология эксперимента, LSN сравнение, скрин/вывод `pg_stat_replication` нового мастера, вывод по потерям (при FIRST 1 кворум подтверждает на гарантированном узле — потеря подтверждённых транзакций не наблюдается; HTTP-фейлы = незаписанные транзакции, не потери).

- [ ] **Step 4: Commit**

```bash
git add scripts/promote_replica.ps1 docs/reports/replication/ README.md
git commit -m "ex(ДЗ9): эксперимент kill-master, ручной промоушен, проверка потерь"
```

### Task 9: README и финальный отчёт

**Files:**
- Modify: `README.md`
- Modify: `docs/reports/report_replication.md` (довести до полноты ДЗ)

**Interfaces:** Consumes все предыдущие задачи. Produces: финальная сдача.

- [ ] **Step 1: README.** Секция «ДЗ №9 Репликация»:
  - как поднять кластер (`docker compose -f docker-compose.replication.yml up -d`);
  - как запустить бекенд (env по умолчанию и с промоушеном);
  - последовательность полного воспроизведения с нуля (data → indexes → quorum → замеры → эксперимент);
  - включить скрин/код каждого критерия ДЗ.

- [ ] **Step 2: Отчёт.** Пункты критериев ДЗ: «как настроена репликация» (+ pg_stat_replication), «2 запроса переведены на слейв» (main.py diff + счётчики), «нагрузка перешла на слейв» (before/after таблица), «эксперимент с потерями» (Step 3 Task 8).

- [ ] **Step 3: Проверка критериев.** Пройти чек-лист критериев ДЗ и убедиться, что в отчёте есть каждый пункт.

- [ ] **Step 4: Commit**

```bash
git add README.md docs/reports/report_replication.md docs/superpowers
git commit -m "docs(ДЗ9): README + финальный отчёт по репликации"
```
