# ДЗ «Масштабируемая подсистема диалогов» (Citus) — план реализации

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Подсистема диалогов (`/dialog/{user_id}/send`, `/dialog/{user_id}/list`) на шардированном Citus-кластере: single-shard запись/чтение, решардинг без даунтайма под нагрузкой, мониторинг (снимки + Prometheus/Grafana), pytest-набор и отчёт с таблицами/графиками.

**Architecture:** Отдельный стенд `docker-compose.citus.yml`: координатор Citus (локальные tables users/friends/posts/write_test из `init.sql`) + 2 воркера (+ worker3 под профилем `scale`), распределённая `messages` (hash по `dialog_id`, 8 шардов). Приложение — существующий FastAPI-монолит, один пул к координатору. Мониторинг под профилем `monitoring`. Тесты и скрипты выполняются внутри контейнера app.

**Tech Stack:** Python 3.12, FastAPI, psycopg2 (без ORM), Citus 14.2.0-pg17 (`citusdata/citus:14.2.0-pg17`), pytest + httpx (тесты), matplotlib (графики), Prometheus + Grafana + postgres_exporter, docker-compose.

**Spec:** `docs/superpowers/specs/2026-12-02-dialog-sharding-design.md` (читать оба документа; раздел «Отдельная задача модернизации» в этот план НЕ входит — отдельный план после сдачи ДЗ).

## Global Constraints

- Практические прогоны — на удалённом стенде по инструкции `.superpowers/remote-env.md` (gitignored): команды плана написаны для localhost и выполняются внутри контейнера app (`docker compose -f docker-compose.citus.yml exec app ...`); перед прогоном — синхронизация изменённых файлов (scp) и `up -d --build app`, если менялся код приложения/образ. Для citus-стека на хосте нужен также `docker-compose.citus.yml`, `monitoring/`, `tests/`.
- **Сдаваемые артефакты — только localhost.** Перед каждым коммитом: `git diff --cached | Select-String -Pattern (Get-Content .superpowers/hygiene-pattern.txt)` → пусто. Внутренние адреса/креды — только в gitignored `.superpowers/`.
- Существующие endpoints и auth не меняются. Стиль: параметризованные запросы `%s`, `get_db_connection`/`put_db_connection`, комментарии по-русски. Новый код диалогов — в конце `main.py` перед `if __name__ == "__main__":` (строка 417).
- Версии/образы: `citusdata/citus:14.2.0-pg17`, `redis:7-alpine`, `python:3.12-slim`, `prom/prometheus`, `grafana/grafana`, `prometheuscommunity/postgres-exporter`. `POSTGRES_HOST_AUTH_METHOD: trust` — лабораторная настройка, помечается в README/отчёте.
- `requirements.txt` не меняется (httpx и matplotlib уже там). Новый `requirements-dev.txt`: только `pytest` (версия — актуальная стабильная). Dockerfile доустанавливает dev-зависимости (лабораторный стенд, тесты гоняются внутри app).
- `citus.shard_count = 8` до `create_distributed_table`; ключ `dialog_id = f"{min(a,b)}:{max(a,b)}"`; PK `(dialog_id, id)`; FK на users НЕТ (Citus: распределённая → локальная нельзя), существование получателя проверяется SELECT'ом.
- Контракты Otus: `POST /dialog/{user_id}/send` body `{"text": str}` → 200; `GET /dialog/{user_id}/list` → 200 массив `{"from": str, "to": str, "text": str}`, хронологически (ORDER BY id). 400 self-send, 404 несуществующий собеседник, 401 без токена, пустой диалог → `[]`.
- Тесты: `docker compose -f docker-compose.citus.yml exec app pytest tests/ -v`; BASE_URL по умолчанию `http://localhost:8000` (внутри app это сам app).
- `monitoring/data/` и `.pytest_cache/` в .gitignore; PNG отчёта коммитятся в `docs/reports/img/`.
- Ванильные compose-файлы (`docker-compose.yml`, replication, failover) и `init.sql` в этом ДЗ не трогаем.

## Review Focus (пять мест, где скорее всего укусит)

1. **Асимметрия ключа пары.** `dialog_id(A,B)` обязан равняться `dialog_id(B,A)`, иначе сообщения направлений разъедутся по разным диалогам. Проверка: `test_dialog_id_symmetry` (Задача 2) + `test_send_list_both_directions` (Задача 3).
2. **Контракт list.** `from`/`to` — строки, порядок хронологический, пустой диалог → `[]` (не 404). Проверка: `test_list_contract_and_order`, `test_empty_dialog` (Задача 3).
3. **Краевые send.** Self-send → 400, несуществующий получатель → 404, без токена → 401; при ошибке строка в messages НЕ появляется. Проверка: `test_send_edge_cases` (Задача 3).
4. **Multi-shard запросы.** send/list обязаны быть single-shard (router). Проверка: `test_single_shard_routing` через EXPLAIN `Task Count: 1` (Задача 4).
5. **Решардинг под нагрузкой.** Ноль ошибок send/list во время rebalance, counts сходятся, порядок id (BIGSERIAL) не ломается после переноса шарда на новый воркер. Проверка: ассерты `scripts/reshard_demo.py` (Задача 8).

---

### Task 1: Citus-стенд — compose + схема, подъём и проверка кластера

**Files:**
- Create: `docker-compose.citus.yml`, `scripts/dialog_schema.sql`
- Modify: `.gitignore` (+ `monitoring/data/`, `.pytest_cache/`)

**Interfaces:**
- Produces: стенд `docker compose -f docker-compose.citus.yml up -d --build`; сервисы `coordinator` (порт 5432), `worker1`, `worker2`, `worker3` (profile `scale`), `redis` (6379), `app` (8000, env `DB_HOST=coordinator`, `REPLICA_URLS=""`, volumes `./scripts:/app/scripts`, `./tests:/app/tests`); таблица `messages(dialog_id text, id bigserial, sender_id int, recipient_id int, text text, created_at timestamptz, PK(dialog_id,id))` распределена по 8 шардам; воркеры зарегистрированы в `pg_dist_node`.

- [ ] **Step 1: `scripts/dialog_schema.sql`.** Идемпотентный: `CREATE EXTENSION IF NOT EXISTS citus;` → регистрация воркеров (для каждого имени: если нет в `pg_dist_node` — `SELECT citus_add_node('<name>', 5432);`, DO-блок с проверкой) → `CREATE TABLE IF NOT EXISTS messages (...)` по Global Constraints → `SET citus.shard_count = 8;` → `SELECT create_distributed_table('messages', 'dialog_id');` только если таблица ещё не распределена (проверка `pg_dist_partition`). Комментарии по-русски: почему 8 шардов, почему без FK.

- [ ] **Step 2: `docker-compose.citus.yml`.** Образ `citusdata/citus:14.2.0-pg17` у coordinator/worker1/worker2/worker3; у coordinator mounts `./init.sql:/docker-entrypoint-initdb.d/01-init.sql:ro` и `./scripts/dialog_schema.sql:/docker-entrypoint-initdb.d/02-dialog.sql:ro`; `POSTGRES_HOST_AUTH_METHOD: trust`, `POSTGRES_DB: social_network`; healthcheck `pg_isready -U postgres -d social_network` (interval 5s, retries 10) на всех узлах БД; worker3 — `profiles: [scale]`; `redis` и `app` — как в основном compose, но `DB_HOST: coordinator`, `REPLICA_URLS: ""`, depends_on coordinator healthy + workers healthy; у app дополнительно volume `./tests:/app/tests`. Наружу только 5432 (coordinator), 6379, 8000.

- [ ] **Step 3: .gitignore.** Добавить `monitoring/data/` и `.pytest_cache/`.

- [ ] **Step 4: Поднять стенд.** Синхронизация по remote-env.md (новые файлы: compose, scripts/dialog_schema.sql, .gitignore не нужен на хосте). Run: `docker compose -f docker-compose.citus.yml up -d --build`. Expected: coordinator/worker1/worker2/redis/app Up (healthy).

- [ ] **Step 5: Проверить кластер и технические факты Citus.**
Run: `docker compose -f docker-compose.citus.yml exec coordinator psql -U postgres -d social_network -c "SELECT nodename, nodeport, isactive FROM pg_dist_node ORDER BY nodename;"`
Expected: worker1, worker2 (isactive t).
Run: `... -c "SELECT count(*) FROM pg_dist_shard WHERE logicalrelid='messages'::regclass;"` → 8.
Run: `... -c "SHOW wal_level;"` на coordinator и на worker1 → logical.
Run: `... -c "SELECT extname FROM pg_extension;"` на worker1 → citus есть.
Run: `... -c "INSERT INTO messages (dialog_id, sender_id, recipient_id, text) VALUES ('1:2',1,2,'t1'),('1:2',2,1,'t2') RETURNING id;"` → id возрастают; `SELECT id FROM messages WHERE dialog_id='1:2' ORDER BY id;` → порядок t1,t2. Затем `DELETE FROM messages WHERE dialog_id='1:2';`.

- [ ] **Step 6: Чистота + Commit.** Hygiene-греп → пусто.

```bash
git add docker-compose.citus.yml scripts/dialog_schema.sql .gitignore
git commit -m "feat(dialog): Citus-стенд coordinator+2 воркера, схема messages (8 шардов)"
```

---

### Task 2: Хелпер dialog_id + юнит-тесты (TDD), pytest в образе

**Files:**
- Create: `dialogs.py`, `tests/test_dialog_id.py`, `requirements-dev.txt`
- Modify: `Dockerfile` (+ установка requirements-dev.txt), `docker-compose.citus.yml` (volume `./tests:/app/tests` уже есть из Task 1 — проверить)

**Interfaces:**
- Produces: `dialogs.dialog_id(a: int, b: int) -> str` — `f"{min(a, b)}:{max(a, b)}"`. Используется в Task 3 (main.py) и Task 4/8 (скрипты/тесты импортировать не могут внутри app — там dialogs.py есть в образе, ок).

- [ ] **Step 1: Падающий тест.** `tests/test_dialog_id.py`:

```python
from dialogs import dialog_id

def test_dialog_id_symmetry():
    assert dialog_id(3, 7) == dialog_id(7, 3)

def test_dialog_id_format():
    assert dialog_id(7, 3) == "3:7"

def test_dialog_id_distinct_pairs():
    assert dialog_id(1, 2) != dialog_id(1, 3)
```

- [ ] **Step 2: pytest в образе.** `requirements-dev.txt`: `pytest==<актуальная стабильная>`. Dockerfile: после установки requirements.txt — `COPY requirements-dev.txt .` + `RUN pip install --no-cache-dir -r requirements-dev.txt`. Синхронизация + `up -d --build app`.

- [ ] **Step 3: Прогон — падение.** Run (внутри app): `pytest tests/test_dialog_id.py -v`. Expected: FAIL/ERROR `ModuleNotFoundError: No module named 'dialogs'`.

- [ ] **Step 4: Минимальная реализация.** `dialogs.py`: модуль с `dialog_id(a: int, b: int) -> str` (docstring по-русски: ключ шардирования, симметрия пары, защита от Леди Гаги). Синхронизация + `up -d --build app`.

- [ ] **Step 5: Прогон — успех.** Run: `pytest tests/test_dialog_id.py -v`. Expected: 3 PASS.

- [ ] **Step 6: Commit.**

```bash
git add dialogs.py tests/test_dialog_id.py requirements-dev.txt Dockerfile
git commit -m "feat(dialog): хелпер dialog_id, pytest в образе, юнит-тесты симметрии пары"
```

---

### Task 3: API send/list + интеграционные тесты (TDD)

**Files:**
- Modify: `main.py` (секция диалогов перед строкой 417 `if __name__ == "__main__":`)
- Create: `tests/conftest.py`, `tests/test_dialog_api.py`

**Interfaces:**
- Consumes: `dialogs.dialog_id`, `get_current_user_id` (main.py:202), `get_db_connection`/`put_db_connection`.
- Produces: `POST /dialog/{user_id}/send` (body `{"text": str}` → 200 `{"message": ...}`), `GET /dialog/{user_id}/list` → 200 `[{"from": str, "to": str, "text": str}]`. Фикстуры conftest для Task 4: `client` (httpx.Client с base_url), `users` (dict имя→{"id": int, "token": str} для A/B/C), `db` (psycopg2-соединение к координатору, env DB_HOST/DB_PORT/DB_NAME/DB_USER/DB_PASSWORD).

- [ ] **Step 1: Фикстуры `tests/conftest.py`.** `BASE_URL = os.getenv("BASE_URL", "http://localhost:8000")`; фикстура `users` (session): регистрация A/B/C через `POST /user/register` (username уникален `uuid4().hex`, обязательные поля по модели UserCreate), логин `POST /login` (form data) → token; `client` — httpx.Client(base_url=BASE_URL); `db` — psycopg2.connect по env с `cursor_factory=psycopg2.extras.RealDictCursor` (тесты читают строки как dict), yield, close. Регистрация/логин — как в scripts/verify_feed.py (стиль проекта).

- [ ] **Step 2: Падающие тесты `tests/test_dialog_api.py`.**

```python
def test_send_list_both_directions(client, users):
    a, b = users["A"], users["B"]
    r = client.post(f"/dialog/{b['id']}/send", json={"text": "привет от A"},
                    headers={"Authorization": f"Bearer {a['token']}"})
    assert r.status_code == 200
    client.post(f"/dialog/{a['id']}/send", json={"text": "ответ B"},
                headers={"Authorization": f"Bearer {b['token']}"})
    for who, other in ((a, b), (b, a)):
        r = client.get(f"/dialog/{other['id']}/list",
                       headers={"Authorization": f"Bearer {who['token']}"})
        assert r.status_code == 200
        body = r.json()
        assert [m["text"] for m in body] == ["привет от A", "ответ B"]
        assert body[0]["from"] == str(a["id"]) and body[0]["to"] == str(b["id"])
        assert body[1]["from"] == str(b["id"]) and body[1]["to"] == str(a["id"])

def test_empty_dialog(client, users):
    r = client.get(f"/dialog/{users['C']['id']}/list",
                   headers={"Authorization": f"Bearer {users['A']['token']}"})
    assert r.status_code == 200 and r.json() == []

def test_send_edge_cases(client, users, db):
    a = users["A"]
    h = {"Authorization": f"Bearer {a['token']}"}
    assert client.post(f"/dialog/{a['id']}/send", json={"text": "self"}, headers=h).status_code == 400
    assert client.post("/dialog/99999999/send", json={"text": "x"}, headers=h).status_code == 404
    assert client.post(f"/dialog/{users['B']['id']}/send", json={"text": "x"}).status_code == 401
    with db.cursor() as cur:
        cur.execute("SELECT count(*) AS c FROM messages WHERE sender_id = %s AND text IN ('self', 'x')", (a["id"],))
        assert cur.fetchone()["c"] == 0
```

(плюс `test_list_isolation`: сообщения A↔B не видны в list A↔C — тем же паттерном.)

- [ ] **Step 3: Прогон — падение.** Run: `pytest tests/test_dialog_api.py -v`. Expected: FAIL (404 на отсутствующих маршрутах).

- [ ] **Step 4: Реализация в `main.py`.** Секция-комментарий в стиле проекта. Модель `DialogSend(BaseModel): text: str`. `send`: `user_id == current_user_id` → 400; `SELECT id FROM users WHERE id = %s` → нет → 404; `INSERT INTO messages (dialog_id, sender_id, recipient_id, text) VALUES (%s, %s, %s, %s)` с `dialogs.dialog_id(current_user_id, user_id)`; commit; 200. `list`: проверка существования собеседника (404); `SELECT sender_id, recipient_id, text FROM messages WHERE dialog_id = %s ORDER BY id`; ответ `[{"from": str(...), "to": str(...), "text": ...}]`. Оба — `Depends(get_current_user_id)`, try/finally с put_db_connection.

- [ ] **Step 5: Прогон — успех.** Синхронизация main.py + `up -d --build app`. Run: `pytest tests/ -v`. Expected: все PASS (юнит + API).

- [ ] **Step 6: Commit.**

```bash
git add main.py tests/conftest.py tests/test_dialog_api.py
git commit -m "feat(dialog): API send/list по спеке Otus, интеграционные pytest-сценарии"
```

---

### Task 4: Тесты шардирования — размещение, single-shard, Леди Гага

**Files:**
- Create: `tests/test_sharding.py`

**Interfaces:**
- Consumes: фикстуры `client`, `users`, `db` (Task 3); SQL-вьюхи Citus `pg_dist_node`, `pg_dist_shard`, `pg_dist_shard_placement`, функция `get_shard_id_for_distribution_column('messages', <dialog_id>)`.

- [ ] **Step 1: Тесты.**

```python
def test_eight_shards_on_two_workers(db):
    with db.cursor() as cur:
        cur.execute("""SELECT count(*) AS c FROM pg_dist_shard
                       WHERE logicalrelid = 'messages'::regclass""")
        assert cur.fetchone()["c"] == 8
        cur.execute("""SELECT count(DISTINCT p.nodeport) AS c
                       FROM pg_dist_shard_placement p
                       JOIN pg_dist_shard s ON s.shardid = p.shardid
                       WHERE s.logicalrelid = 'messages'::regclass""")
        assert cur.fetchone()["c"] == 2

def test_single_shard_routing(db):
    with db.cursor() as cur:
        for sql in ("INSERT INTO messages (dialog_id, sender_id, recipient_id, text) VALUES ('900:901', 900, 901, 'x')",
                    "SELECT sender_id, recipient_id, text FROM messages WHERE dialog_id = '900:901' ORDER BY id"):
            cur.execute("EXPLAIN " + sql)
            plan = "\n".join(r[0] for r in cur.fetchall())
            assert "Task Count: 1" in plan
    db.rollback()

def test_lady_gaga_spreads_over_shards(client, users, db):
    # горячий пользователь A шлёт 20 разным получателям (регистрация в тесте),
    # затем по каждому dialog_id — get_shard_id_for_distribution_column;
    # assert: различных shardid > 1 (записи не в одном шарде)
    # cleanup: DELETE FROM messages WHERE sender_id = A в конце теста
```

(Тест Lady Gaga: зарегистрировать 20 получателей через API, отправить по сообщению от A, собрать `dialog_id` пар, для каждого `SELECT get_shard_id_for_distribution_column('messages', %s)`, assert `len(set(shards)) > 1`; cleanup DELETE по sender_id A в конце.)

- [ ] **Step 2: Прогон.** Run: `pytest tests/test_sharding.py -v`. Expected: 3 PASS (если EXPLAIN-формат иной — адаптировать ассерт к фактическому выводу `Task Count`, сохранив смысл single-shard).

- [ ] **Step 3: Commit.**

```bash
git add tests/test_sharding.py
git commit -m "test(dialog): размещение 8 шардов, single-shard EXPLAIN, распределение Леди Гаги"
```

---

### Task 5: Снимки состояния кластера — scripts/cluster_stats.py

**Files:**
- Create: `scripts/cluster_stats.py`

**Interfaces:**
- Produces: CLI `python scripts/cluster_stats.py --label before --out scripts/data/stats_before.json` (каталог создаётся; `scripts/data/` уже в .gitignore). JSON-ключи: `label`, `ts`, `nodes` (nodename/port/isactive), `shards` (shardid, nodename, shardlength), `rebalance` (строки `citus_rebalance_progress()` или []). Используется в Task 8 (до/после) и Task 7 (графики).

- [ ] **Step 1: Реализация.** Подключение к координатору по env (стиль database.py, psycopg2 RealDictCursor); argparse `--label`, `--out`; снимки: `pg_dist_node`, `citus_shards` (shardid, nodename, shardlength), `citus_rebalance_progress()` (если функция пуста/нет активного ребаланса — []); JSON с `ensure_ascii=False`, indent=2; печать краткой сводки (узлы, шардов на узел).

- [ ] **Step 2: Прогон.** Run: `python scripts/cluster_stats.py --label smoke --out scripts/data/stats_smoke.json`. Expected: файл создан, `nodes` = 2 воркера, `shards` = 8 записей, сводка 4+4.

- [ ] **Step 3: Commit.**

```bash
git add scripts/cluster_stats.py
git commit -m "feat(dialog): снимки состояния Citus-кластера для таблиц отчёта"
```

---

### Task 6: Профиль monitoring — exporters + Prometheus + Grafana

**Files:**
- Create: `monitoring/prometheus.yml`, `monitoring/grafana/provisioning/datasources/prometheus.yml`, `monitoring/grafana/provisioning/dashboards/dashboards.yml`, `monitoring/grafana/dashboards/citus.json`
- Modify: `docker-compose.citus.yml` (сервисы профиля `monitoring`)

**Interfaces:**
- Produces: `docker compose -f docker-compose.citus.yml --profile monitoring up -d` поднимает exporter'ы (coordinator/worker1/worker2; exporter worker3 — вместе с worker3 под обоими профилями), Prometheus (9090), Grafana (3000, provisioning datasource+дашборд `citus.json`). Панели: TPS по узлам (`rate(pg_stat_database_xact_commit[1m])`), соединения (`pg_stat_activity_count`), размер БД по узлам (`pg_database_size_bytes`), лаг репликации (`pg_stat_replication` на координаторе).

- [ ] **Step 1: Конфиги.** `monitoring/prometheus.yml`: scrape_configs job `postgres` — static targets exporter-coordinator:9187, exporter-worker1:9187, exporter-worker2:9187 (+ worker3 с меткой node). Grafana provisioning: datasource type prometheus url `http://prometheus:9090`; dashboards provider path `/var/lib/grafana/dashboards`. `citus.json`: uid `citus-cluster`, title «Citus cluster», панели по Interfaces (templating по метке node).

- [ ] **Step 2: compose-сервисы.** `exporter-coordinator/worker1/worker2` (образ `prometheuscommunity/postgres-exporter`, env `DATA_SOURCE_NAME=postgresql://postgres:postgres@<node>:5432/social_network?sslmode=disable`, profiles `[monitoring]`); `exporter-worker3` profiles `[monitoring, scale]`; `prometheus` (port 9090, volume `./monitoring/prometheus.yml:/etc/prometheus/prometheus.yml:ro`, `monitoring/data/prometheus:/prometheus`); `grafana` (port 3000, env `GF_SECURITY_ADMIN_PASSWORD=admin` — лабораторно, volumes provisioning + dashboards + `monitoring/data/grafana:/var/lib/grafana`).

- [ ] **Step 3: Поднять и проверить.** Run: `docker compose -f docker-compose.citus.yml --profile monitoring up -d`.
Run: `curl -s http://localhost:9090/api/v1/targets` → все targets health up.
Run: `curl -s http://localhost:3000/api/health` → database ok.
Run: `curl -s -u admin:admin http://localhost:3000/api/search?query=Citus` → дашборд citus-cluster найден.

- [ ] **Step 4: Commit.**

```bash
git add monitoring/ docker-compose.citus.yml
git commit -m "feat(dialog): профиль monitoring — postgres_exporter, Prometheus, Grafana-дашборд"
```

---

### Task 7: Генератор нагрузки с CSV-метриками + графики отчёта

**Files:**
- Create: `scripts/dialog_load.py`, `scripts/plot_report.py`

**Interfaces:**
- Produces: `python scripts/dialog_load.py --seconds N --pairs K --out scripts/data/load.csv` — потоки шлют/читают через API (httpx, пользователи регистрируются скриптом), per-second строки CSV: `ts,rps_send,rps_list,p50_ms,p95_ms,errors_send,errors_list`; итоговая сводка в stdout (всего запросов, ошибок). `python scripts/plot_report.py --load scripts/data/load.csv --before scripts/data/stats_before.json --after scripts/data/stats_after.json --rebalance-start <iso> --rebalance-end <iso> --outdir docs/reports/img/` → PNG: `load_timeline.png` (RPS+p95, окно ребаланса заштриховано), `shards_before_after.png` (строк/шардов на воркер до/после), при `--lady-json` — `lady_gaga.png`.

- [ ] **Step 1: dialog_load.py.** Регистрация K пар пользователей через API; пул потоков (threading): send в свою пару и list своей пары; учёт латентности и ошибок per-second; CSV-строка каждую секунду; graceful stop по --seconds; exit code 0 только если ошибок 0 (для smoke-прогона).

- [ ] **Step 2: Smoke-прогон.** Run: `python scripts/dialog_load.py --seconds 10 --pairs 4 --out scripts/data/load_smoke.csv`. Expected: CSV ≥ 9 строк, сводка errors=0.

- [ ] **Step 3: plot_report.py.** matplotlib (Agg-backend): таймлайн из CSV (две оси: RPS и p95, axvspan окна ребаланса), бары по snapshots (шардов/байт на воркер до/после), гистограмма Леди Гаги из JSON теста/скрипта; сохранение PNG в --outdir.

- [ ] **Step 4: Прогон графиков.** Run: `python scripts/plot_report.py --load scripts/data/load_smoke.csv --before scripts/data/stats_smoke.json --after scripts/data/stats_smoke.json --outdir scripts/data/img_smoke/`. Expected: 2 PNG созданы, непустые.

- [ ] **Step 5: Commit.**

```bash
git add scripts/dialog_load.py scripts/plot_report.py
git commit -m "feat(dialog): генератор нагрузки с CSV-метриками и графики для отчёта"
```

---

### Task 8: Решардинг без даунтайма под нагрузкой (демо + артефакты)

**Files:**
- Create: `scripts/reshard_demo.py`

**Interfaces:**
- Consumes: `dialog_load` (импорт функции нагрузки или subprocess), `cluster_stats` (снимки), compose-профиль `scale` (worker3 поднят шагом плана ДО запуска скрипта).
- Produces: `python scripts/reshard_demo.py --seconds 120 --out scripts/data/reshard_summary.json` — сам делает: снимок before → `citus_add_node('worker3', 5432)` если нет → старт нагрузки (в процессе) → `citus_rebalance_start()` → poll `citus_rebalance_progress()` до завершения (таймаут 10 мин) → снимок after → стоп нагрузки → ассерты: errors_send+errors_list == 0; count(messages) after >= before + отправленные; размещение шардов на 3 узлах (макс-мин ≤ 1); max(id) продолжает расти после переноса. Пишет summary JSON (окна ребаланса ISO, counts, размещение, ошибки) + CSV нагрузки для plot_report.

- [ ] **Step 1: Реализация скрипта** по Interfaces (подключение к координатору по env; нагрузка — `import dialog_load`: при запуске `python scripts/reshard_demo.py` sys.path[0] = /app/scripts, модуль виден; SQL-вызовы citus через psycopg2).

- [ ] **Step 2: Поднять worker3.** Run: `docker compose -f docker-compose.citus.yml --profile scale --profile monitoring up -d`. Expected: worker3 + exporter-worker3 Up.

- [ ] **Step 3: Прогон демо.** Run: `python scripts/reshard_demo.py --seconds 120 --out scripts/data/reshard_summary.json`. Expected: stdout PASS по всем ассертам; summary JSON создан; в `pg_dist_node` 3 воркера; шарды 3/3/2.

- [ ] **Step 4: Графики и скриншоты.** Run: `python scripts/plot_report.py --load <csv из summary> --before scripts/data/stats_before.json --after scripts/data/stats_after.json --rebalance-start ... --rebalance-end ... --outdir docs/reports/img/`. Скриншоты Grafana во время ребаланса: SSH-туннель `ssh -L 3000:localhost:3000 -L 9090:localhost:9090 <хост из remote-env.md>` (локально, не коммитится), браузер `http://localhost:3000` → PNG в `docs/reports/img/` (на скриншотах только localhost).

- [ ] **Step 5: Повторный pytest.** Run: `pytest tests/ -v`. Expected: все PASS на 3 воркерах. Тест `test_eight_shards_on_two_workers` переименовать в `test_shards_spread_over_workers`: число узлов брать из `pg_dist_node` (не хардкодить 2), ассерт — шарды распределены по всем активным воркерам, макс-мин размещения ≤ 1.

- [ ] **Step 6: Commit.**

```bash
git add scripts/reshard_demo.py tests/test_sharding.py docs/reports/img/
git commit -m "feat(dialog): решардинг под нагрузкой без даунтайма, графики и скриншоты"
```

---

### Task 9: Отчёт + README (localhost), финальная чистота

**Files:**
- Create: `docs/reports/report_dialog.md`
- Modify: `README.md` (раздел ДЗ «Диалоги»)

**Interfaces:**
- Consumes: артефакты прогонов (summary JSON, CSV, PNG, скриншоты), тесты.

- [ ] **Step 1: Отчёт.** Структура (образец — docs/reports/report_feed.md): схема messages и обоснование ключа `dialog_id` (Леди Гага, single-shard); таблица размещения шардов до/после (из снимков); router-статистика/EXPLAIN; процесс решардинга без даунтайма (что делает rebalancer, почему запись не блокируется) + фактические цифры (окно, перенесённые шарды, ошибки=0); график таймлайна нагрузки; демонстрация Леди Гаги (таблица+гистограмма); скриншоты Grafana; инструкция запуска **на localhost** (compose, профили scale/monitoring, pytest); лабораторные оговорки (trust, admin/admin).

- [ ] **Step 2: README.** Раздел ДЗ: запуск `docker compose -f docker-compose.citus.yml up -d --build`, профили, endpoints диалогов, pytest-команда, ссылка на отчёт.

- [ ] **Step 3: Финальная проверка.** Run: `pytest tests/ -v` → все PASS; hygiene-греп staged → пусто; греп отслеживаемых файлов на внутренние адреса (паттерн из `.superpowers/hygiene-pattern.txt`) → пусто.

- [ ] **Step 4: Commit.**

```bash
git add docs/reports/report_dialog.md README.md
git commit -m "docs(dialog): отчёт ДЗ с таблицами/графиками, README стенда Citus"
```

---

## После сдачи ДЗ

Задача модернизации (миграция всех данных ванильного кластера на Citus, вывод ванильных контейнеров) — **отдельный план** (`docs/superpowers/plans/<date>-citus-migration.md`), составляется после сдачи ДЗ по разделу спеки «Отдельная задача модернизации».