# ДЗ «Лента постов от друзей» — план реализации

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Лента постов друзей (≤1000, новые сверху) читается из Redis-кэша; fan-out при записи с корректной инвалидацией; перестройка кэшей из БД; весь стек поднимается `docker compose up`.

**Architecture:** FastAPI-монолит (существующий) + новые таблицы `friends`/`posts` в PostgreSQL + Redis (лента на пользователя — ZSET score=seq, тела постов — JSON-STRING). Fan-out синхронный в обработчиках, только в «тёплые» ключи лент; холодная лента лениво перестраивается из БД при чтении. При недоступном Redis — SQL-fallback.

**Tech Stack:** Python 3.12, FastAPI, psycopg2 (без ORM), redis-py 8.2.0, PostgreSQL 18, redis:7-alpine, docker-compose, httpx (верификация).

**Spec:** `docs/superpowers/specs/2026-12-01-feed-cache-design.md` (читать оба документа; матрица инвалидации в спеке — источник правды).

## Global Constraints

- Практические прогоны — на удалённом стенде по инструкции `.superpowers/remote-env.md` (gitignored): команды плана написаны для localhost и выполняются внутри контейнера app (`docker compose exec app python scripts/...`); перед прогоном — синхронизация изменённых файлов и `up -d --build app`, если менялся код приложения.
- **Сдаваемые артефакты — только localhost.** Перед каждым коммитом: `git diff --cached | Select-String -Pattern (Get-Content .superpowers/hygiene-pattern.txt)` → пусто (приватные значения паттерна — только в gitignored `.superpowers/`, в отслеживаемых файлах их нет). Внутренние адреса/креды — только в `.superpowers/`.
- Существующие endpoints и auth не меняются (кроме добавления claim `uid` в `/login`). Стиль: параметризованные запросы `%s`, `get_db_connection`/`put_db_connection`, комментарии по-русски.
- pytest нет: верификация — `scripts/verify_feed.py` (сценарии с assert, PASS/FAIL, exit code) + команды с ожидаемым выводом.
- Версии: `redis==8.2.0`, образы `postgres:18`, `redis:7-alpine`, `python:3.12-slim`.
- `FEED_LIMIT = 1000`; fan-out/backfill НИКОГДА не создаёт ключ ленты (только существующие); offset за пределами кэша → пустой ответ без SQL-добора.
- `scripts/data/` в .gitignore; `posts.txt` в репозиторий не коммитится.
- API-контракты — из спеки Otus (таблица в дизайн-доке): `/friend/add/{user_id}` + алиас `/friend/set/{user_id}`, `/friend/delete/{user_id}`, `POST /post/create` → 200 JSON-строка id, `PUT /post/update`, `PUT /post/delete/{id}`, `GET /post/get/{id}`, `GET /post/feed?offset&limit`. `author_user_id` в ответах — строка.

## Review Focus (пять мест, где скорее всего укусит)

1. **Холодный ключ ленты + fan-out.** После FLUSHDB создание поста не должно рождать «частичную» ленту из одного поста: чтение обязано вернуть полную перестройку из БД. Проверка: `scenario_cold_key` (Задача 3).
2. **Устаревшее тело поста после update.** Лента обязана показать новый текст сразу после `/post/update`. Проверка: `scenario_feed_invalidation` (Задача 3).
3. **Остаточные посты после delete поста / удаления друга.** Пост исчезает из лент всех друзей; при unfriend посты бывшего друга исчезают из моей ленты. Проверка: `scenario_feed_invalidation` (Задача 3).
4. **Лимит 1000 и пагинация.** При >1000 постов друга в ленте ровно 1000 самых свежих; `offset=1000` → `[]`; порядок — новые сверху. Проверка: `scenario_feed_cap` (Задача 4).
5. **Redis недоступен.** Запись поста/друга проходит (200), лента отдаётся SQL-fallback'ом, без 500. Проверка: ручной шаг stop/start redis (Задача 3). Дополнительно: старый токен без `uid` → fallback username→id (Задача 2).

---

### Task 1: Инфраструктура — docker-стек (db + redis + app) и схема БД

**Files:**
- Modify: `init.sql` (добавить в конец)
- Modify: `docker-compose.yml`
- Modify: `requirements.txt` (+ `redis==8.2.0`)
- Modify: `.gitignore` (+ `scripts/data/`)
- Create: `Dockerfile`, `.dockerignore`

**Interfaces:**
- Produces: работающий стек `docker compose up -d --build`; таблицы `friends(user_id, friend_id)` и `posts(id uuid, author_user_id int, text, created_at, seq bigserial)`; env app: `DB_HOST=db`, `REDIS_URL=redis://redis:6379/0`; volume `./scripts:/app/scripts`.

- [ ] **Step 1: Схема БД.** В `init.sql` добавить (стиль существующих комментариев):

```sql
CREATE TABLE IF NOT EXISTS friends (
    user_id   INTEGER NOT NULL REFERENCES users(id),
    friend_id INTEGER NOT NULL REFERENCES users(id),
    PRIMARY KEY (user_id, friend_id),
    CHECK (user_id <> friend_id)
);
CREATE TABLE IF NOT EXISTS posts (
    id             UUID PRIMARY KEY,
    author_user_id INTEGER NOT NULL REFERENCES users(id),
    text           TEXT NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    seq            BIGSERIAL
);
CREATE INDEX IF NOT EXISTS idx_posts_author_seq ON posts (author_user_id, seq DESC);
```

- [ ] **Step 2: Dockerfile + .dockerignore.** `Dockerfile`: FROM python:3.12-slim, WORKDIR /app, COPY requirements.txt + `pip install --no-cache-dir -r`, COPY . ., CMD `["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]`. `.dockerignore`: `venv/`, `.git/`, `.superpowers/`, `__pycache__/`, `docs/`, `scripts/data/`, `replication/`.

- [ ] **Step 3: compose.** В `docker-compose.yml`: у `db` — healthcheck `pg_isready -U postgres -d social_network` (interval 5s, retries 10). Новые сервисы: `redis` (redis:7-alpine, container_name social_redis, ports 6379:6379) и `app` (build ., container_name social_app, ports 8000:8000, environment: DB_HOST=db, DB_PORT=5432, DB_NAME=social_network, DB_USER=postgres, DB_PASSWORD=postgres, REDIS_URL=redis://redis:6379/0; volumes `./scripts:/app/scripts`; depends_on: db condition service_healthy, redis condition service_started).

- [ ] **Step 4: requirements + .gitignore.** `redis==8.2.0` в requirements.txt; `scripts/data/` в .gitignore.

- [ ] **Step 5: Поднять стек и проверить.** На стенде (bootstrap по remote-env.md, если ещё не было):

Run: `docker compose up -d --build`
Expected: три контейнера Up (db healthy).

Run: `docker compose exec db psql -U postgres -d social_network -c "\dt"`
Expected: users, write_test, friends, posts.

Run: `docker compose exec redis redis-cli ping`
Expected: PONG.

Run: `docker compose exec app python -c "import urllib.request; print(urllib.request.urlopen('http://localhost:8000/docs').status)"`
Expected: 200.

- [ ] **Step 6: Чистота + Commit.** Проверка staged грепом (Global Constraints) → пусто.

```bash
git add init.sql docker-compose.yml requirements.txt .gitignore Dockerfile .dockerignore
git commit -m "feat(feed): docker-стек db+redis+app, схема friends/posts"
```

---

### Task 2: API друзей и CRUD постов (без кэша) + верификатор

**Files:**
- Modify: `main.py` (login: claim uid; новые модели, зависимость, 6 маршрутов)
- Create: `scripts/verify_feed.py`

**Interfaces:**
- Consumes: таблицы Task 1; `auth.create_access_token/SECRET_KEY/ALGORITHM`; `database.get_db_connection/put_db_connection`.
- Produces: зависимость `get_current_user_id(token: str = Depends(oauth2_scheme)) -> int` (claim `uid`, fallback SELECT id по username); маршруты из Global Constraints; `scripts/verify_feed.py` — каркас: `BASE_URL = os.getenv("BASE_URL", "http://localhost:8000")`, httpx.Client, helpers `register(suffix) -> (user_id: int, token: str)` и `login(username, password) -> str`, список `SCENARIOS: list[tuple[str, Callable]]`, runner печатает `PASS <name>` / `FAIL <name>` + traceback, exit 1 при любом FAIL. Имена пользователей уникальны per run (uuid-суффикс). Сценарии: `scenario_friends`, `scenario_posts_crud`, `scenario_old_token`.

- [ ] **Step 1: Сценарии в verify_feed.py (тесты до кода).**
  - `scenario_friends`: A добавляет B → 200; повтор → 200; в БД ровно 2 строки дружбы (A→B и B→A); добавление себя → 400; несуществующий id → 404; delete → 200 и 0 строк; повторный delete → 200.
  - `scenario_posts_crud`: A создаёт пост `{text}` → 200, тело — JSON-строка UUID; `GET /post/get/{id}` → `{id, text, author_user_id == str(A_id)}`; B update чужого → 403; A update → 200 и новый текст в get; update несуществующего → 404; B delete чужого → 403; A delete → 200; get удалённого → 404; повторный delete → 404.
  - `scenario_old_token`: токен, созданный `jose.jwt.encode({"sub": username}, SECRET_KEY, algorithm=ALGORITHM)` без uid → `POST /post/create` проходит (fallback).

- [ ] **Step 2: Прогон — новые сценарии падают.**

Run: `docker compose exec app python scripts/verify_feed.py`
Expected: FAIL scenario_friends / scenario_posts_crud / scenario_old_token (404/405 — маршрутов нет).

- [ ] **Step 3: Реализация в main.py.**
  - `/login`: в `create_access_token` добавить `"uid": db_user['id']`.
  - `get_current_user_id`: decode → `uid` если есть, иначе SELECT id по `sub`; 401 при невалидном токене/отсутствующем пользователе.
  - Модели: `PostCreate{text: str}`, `PostUpdate{id: str, text: str}`, `Post{id: str, text: str, author_user_id: str}`.
  - `PUT /friend/add/{user_id}` и алиас `PUT /friend/set/{user_id}` на один обработчик: 404 если цели нет, 400 на себя, INSERT двух строк `ON CONFLICT DO NOTHING`, commit.
  - `PUT /friend/delete/{user_id}`: DELETE обеих строк, commit (idempotent).
  - `POST /post/create`: `INSERT INTO posts (id, author_user_id, text) VALUES (%s,%s,%s) RETURNING seq` c `uuid4()`; commit; вернуть id строкой (JSON-строка, 200).
  - `PUT /post/update` / `PUT /post/delete/{id}`: SELECT автора → 404/403; UPDATE/DELETE; commit.
  - `GET /post/get/{id}`: SELECT → 404; ответ `Post` (author_user_id строкой).
  - Все соединения — master, `try/finally put_db_connection` по стилю проекта.

- [ ] **Step 4: Прогон — всё проходит.**

Run: `docker compose exec app python scripts/verify_feed.py`
Expected: PASS все три сценария, exit 0.

- [ ] **Step 5: Чистота + Commit.**

```bash
git add main.py scripts/verify_feed.py
git commit -m "feat(feed): API друзей и CRUD постов, uid в токене, верификатор"
```

---

### Task 3: Redis-кэш — лента, fan-out, инвалидация

**Files:**
- Create: `feed_cache.py`
- Modify: `main.py` (подключить кэш в обработчики, `GET /post/feed`)
- Modify: `scripts/verify_feed.py` (+ 3 сценария)

**Interfaces:**
- Consumes: маршруты Task 2; таблицы Task 1.
- Produces (`feed_cache.py`, все redis-операции best-effort: `redis.RedisError` логируется и не роняет запрос):
  - `FEED_LIMIT = 1000`; `REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")`
  - `get_redis() -> redis.Redis` — ленивый синглтон, `decode_responses=True`, `socket_connect_timeout=1, socket_timeout=1`
  - `cache_post(post: dict) -> None` — SET `post:{id}` JSON `{id, text, author_user_id}` (строки)
  - `get_cached_post(post_id: str) -> dict | None`
  - `fanout_post(post_id: str, seq: int, friend_ids: list[int]) -> None` — ZADD `feed:{u}` score=seq + `ZREMRANGEBYRANK 0 -1001`, **только в существующие ключи**
  - `remove_post_from_feeds(post_id: str, friend_ids: list[int]) -> None` — ZREM
  - `backfill_friend_feed(conn, user_id: int, friend_id: int) -> None` — последние 1000 постов друга (SQL по `idx_posts_author_seq`) в тёплый `feed:{user_id}` + обрезка; тела кэшируются
  - `remove_friend_posts(conn, user_id: int, friend_id: int) -> None` — ZREM id последних 1000 постов друга из тёплой ленты
  - `rebuild_feed(conn, user_id: int) -> list[dict]` — SQL ленты (JOIN friends, ORDER BY seq DESC LIMIT 1000), перезапись ZSET + тел, возврат API-формата новые сверху
  - `get_feed(conn, user_id: int, offset: int, limit: int) -> list[dict]` — ZREVRANGE + MGET; ключа нет → rebuild_feed; промах тела → SELECT + cache_post; member без поста в БД → ZREM и пропуск; RedisError → `sql_feed`
  - `sql_feed(conn, user_id: int, offset: int, limit: int) -> list[dict]` — тот же SQL с OFFSET/LIMIT (fallback)
  - `GET /post/feed`: `offset: int = Query(0, ge=0)`, `limit: int = Query(10, ge=1, le=1000)` → `get_feed` (master-соединение).

- [ ] **Step 1: Сценарии (тесты до кода).** В verify_feed.py:
  - `scenario_feed_basic`: A+ B, B+C друзья; B создаёт 3 поста; лента A (GET /post/feed) — 3 поста B, новые сверху, author_user_id строкой; свой пост A в ленту A не попадает; лента C содержит посты B; `offset=1&limit=1` → второй по свежести; `limit=0` → 422.
  - `scenario_feed_invalidation`: update поста B → новый текст виден в ленте A; delete поста → исчез из лент A и C; A удаляет B → посты B исчезли из ленты A, у C остались.
  - `scenario_cold_key`: `get_redis().flushdb()`; B создаёт пост; лента A содержит ВСЕ посты B (полная перестройка), а не только новый.
  - Runner: сценарии выполняются в порядке списка; каждый создаёт своих пользователей.

- [ ] **Step 2: Прогон — новые сценарии падают.**

Run: `docker compose exec app python scripts/verify_feed.py`
Expected: FAIL scenario_feed_basic (404 /post/feed), старые — PASS.

- [ ] **Step 3: Реализация feed_cache.py** по сигнатурам Interfaces. Warm-key проверка — EXISTS в pipeline перед ZADD (или Lua) — решение строителя; поведение фиксировано: fanout/backfill не создаёт ключ.

- [ ] **Step 4: Подключение в main.py.** create: после коммита `cache_post` + `fanout_post` (список друзей SELECT из БД). update: после коммита `cache_post`. delete: после коммита DEL тела + `remove_post_from_feeds`. friend/add: после коммита `backfill_friend_feed` в обе стороны. friend/delete: после коммита `remove_friend_posts` в обе стороны. `/post/get`: сначала `get_cached_post`, промах — БД + `cache_post`. Новый маршрут `/post/feed`.

- [ ] **Step 5: Прогон — всё проходит.**

Run: `docker compose exec app python scripts/verify_feed.py`
Expected: PASS все сценарии, exit 0.

- [ ] **Step 6: Ручная проверка деградации (Review Focus #5).**

Run: `docker compose stop redis` → `docker compose exec app python scripts/verify_feed.py`
Expected: сценарии с flushdb падают ожидаемо (redis недоступен), но `scenario_posts_crud` и `scenario_friends` — PASS (запись не зависит от Redis). Дополнительно вручную: создать пост и GET /post/feed → 200 с корректными данными (SQL-fallback).
Run: `docker compose start redis` → повторный полный прогон → PASS все.

- [ ] **Step 7: Чистота + Commit.**

```bash
git add feed_cache.py main.py scripts/verify_feed.py
git commit -m "feat(feed): Redis-кэш ленты, fan-out и инвалидация, SQL-fallback"
```

---

### Task 4: Перестройка кэшей из СУБД

**Files:**
- Create: `scripts/rebuild_feeds.py`
- Modify: `scripts/verify_feed.py` (+ 3 сценария)

**Interfaces:**
- Consumes: `feed_cache.rebuild_feed(conn, user_id)`, `feed_cache.get_redis()`, `database.get_db_connection/put_db_connection`.
- Produces: CLI `python scripts/rebuild_feeds.py [--user-id N]` — без флага перестраивает ленты всех пользователей с друзьями (батчами по 500, SELECT DISTINCT user_id FROM friends), с флагом — одного; печатает число перестроенных лент. Ленивая перестройка уже работает (Task 3).

- [ ] **Step 1: Сценарии (тесты до кода).**
  - `scenario_lazy_rebuild`: flushdb → GET ленты A == эталонный SQL (порядок id); тела постов снова в кэше (EXISTS).
  - `scenario_rebuild_script`: flushdb → `subprocess.run([sys.executable, "scripts/rebuild_feeds.py", "--user-id", str(A_id)], check=True)` → ZCARD `feed:A` == числу постов друзей (≤1000); GET ленты совпадает с эталоном.
  - `scenario_feed_cap`: bulk-INSERT 1050 постов друга B (execute_values, uuid4) → rebuild → ZCARD `feed:A` == 1000; GET `?limit=1000` → 1000 постов, первый — самый свежий из вставленных; `offset=1000` → `[]`.

- [ ] **Step 2: Прогон — новые сценарии падают.**

Run: `docker compose exec app python scripts/verify_feed.py`
Expected: FAIL scenario_rebuild_script (скрипта нет); scenario_lazy_rebuild и scenario_feed_cap могут пройти/упасть — зафиксировать фактический вывод.

- [ ] **Step 3: Реализация scripts/rebuild_feeds.py** по Interfaces (env БД/Redis как в database.py; соединение master; put_db_connection в finally).

- [ ] **Step 4: Прогон — всё проходит.**

Run: `docker compose exec app python scripts/verify_feed.py`
Expected: PASS все сценарии, exit 0.

- [ ] **Step 5: Чистота + Commit.**

```bash
git add scripts/rebuild_feeds.py scripts/verify_feed.py
git commit -m "feat(feed): перестройка кэшей из БД — скрипт и сценарии лимита 1000"
```

---

### Task 5: Тестовые данные (posts.txt Otus)

**Files:**
- Create: `scripts/generate_posts.py`

**Interfaces:**
- Consumes: таблицы Task 1; `feed_cache.rebuild_feed`; существующие анкеты (`scripts/generate_data.py`, username `user1..userN`).
- Produces: CLI `python scripts/generate_posts.py [--users 1000] [--friends 10] [--posts 0]` (0 = все строки файла). Тексты: `scripts/data/posts.txt`, при отсутствии скачивается с `https://raw.githubusercontent.com/OtusTeam/highload/master/homework/posts.txt`. Дружбы: случайные симметричные среди первых `--users` id (≈`--friends` на пользователя, без себя и дублей). Посты: bulk INSERT (`execute_values`), автор — случайный из выбранных. После наполнения — rebuild лент выбранных пользователей. Печатает counts.

- [ ] **Step 1: Реализация скрипта** по Interfaces.

- [ ] **Step 2: Наполнение стенда.**

Run: `docker compose exec app python scripts/generate_data.py` (если анкет ещё нет; ~1 млн, несколько минут)
Run: `docker compose exec app python scripts/generate_posts.py --users 1000 --friends 10 --posts 20000`
Expected: counts: friends ≈ 10000 строк (2 строки на связь), posts = 20000, перестроено 1000 лент.

- [ ] **Step 3: Spot-check.**

Run: `docker compose exec db psql -U postgres -d social_network -c "SELECT count(*) FROM posts; SELECT count(*) FROM friends;"`
Expected: 20000 / ≈10000.
Run: `docker compose exec app python -c "from database import get_db_connection, put_db_connection; from feed_cache import get_redis; c=get_db_connection(); cur=c.cursor(); cur.execute('SELECT user_id FROM friends LIMIT 1'); u=cur.fetchone()['user_id']; put_db_connection(c); print(get_redis().zcard(f'feed:{u}'))"`
Expected: число >0 и ≤1000.

- [ ] **Step 4: Чистота + Commit.** Убедиться, что `scripts/data/posts.txt` НЕ staged.

```bash
git add scripts/generate_posts.py
git commit -m "feat(feed): генератор тестовых данных — дружбы и посты из posts.txt Otus"
```

---

### Task 6: Замер, отчёт, README, финальная проверка

**Files:**
- Create: `scripts/measure_feed.py`, `docs/reports/report_feed.md`
- Modify: `README.md`

**Interfaces:**
- Consumes: весь стек + данные Task 5; `feed_cache.sql_feed`.
- Produces: CLI `python scripts/measure_feed.py [--requests 200] [--friends 20]` — регистрирует своего пользователя через API, добавляет `--friends` случайных сгенерированных пользователей с постами (через `/friend/add`), замеряет latency `GET /post/feed?limit=10` (httpx) против прямого `sql_feed` (psycopg2), печатает avg/p50/p95 мс по обоим. Отчёт — все команды localhost.

- [ ] **Step 1: measure_feed.py** по Interfaces.

- [ ] **Step 2: Замер на стенде.**

Run: `docker compose exec app python scripts/measure_feed.py --requests 200`
Expected: avg/p50/p95 кэша заметно ниже SQL; числа сохранить для отчёта.

- [ ] **Step 3: Финальный полный прогон.**

Run: `docker compose exec app python scripts/verify_feed.py`
Expected: PASS все сценарии, exit 0.

- [ ] **Step 4: Отчёт docs/reports/report_feed.md** (образец — прошлые отчёты): цель, схема БД, структура кэша, матрица инвалидации, результаты сценариев (PASS-вывод), демонстрация перестройки (flushdb → rebuild), таблица замера кэш vs SQL, известные ограничения (окна рассогласования синхронного fan-out, микро-неупорядоченность seq), инструкция запуска на localhost (`docker compose up -d --build`, скрипты через `docker compose exec app`).

- [ ] **Step 5: README.** Раздел ДЗ «Лента»: запуск стека, новые endpoints, скрипты (generate_posts, rebuild_feeds, verify_feed, measure_feed), ссылка на отчёт. Все команды — localhost.

- [ ] **Step 6: Финальная чистота + Commit.**

Run: `git diff --cached | Select-String -Pattern (Get-Content .superpowers/hygiene-pattern.txt)` → пусто; `git status` — нет scripts/data/ и .superpowers/.

```bash
git add scripts/measure_feed.py docs/reports/report_feed.md README.md
git commit -m "docs(feed): отчёт ДЗ, замер кэш vs SQL, инструкция запуска"
```