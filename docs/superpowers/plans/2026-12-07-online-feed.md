# Онлайн-обновление ленты (WebSocket + RabbitMQ) — план реализации

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Сделать fan-out ленты отложенным через RabbitMQ, доставлять события о новых постах только друзьям автора по WebSocket `/post/feed/posted`, масштабировать WS-сервис и реализовать chunked fan-out для «эффекта Леди Гаги», с метриками Prometheus и дашбордом Grafana.

**Architecture:** `POST /post/create` пишет пост в PostgreSQL и публикует `post.created` в topic-exchange `posts`. Воркер `feed.materialize` перечитывает пост из БД, материализует Redis-ленты друзей (warm-key-only) и публикует per-user события `post.<uid>` в `ws.events`. Отдельный stateless WS-сервис на каждое соединение объявляет exclusive auto-delete очередь с routing key пользователя и шлёт JSON в сокет. Селебрити (друзей больше порога) режется на чанки, которые разбирают несколько воркеров. Prometheus собирает метрики RabbitMQ/API/воркера/WS, Grafana показывает дашборд.

**Tech Stack:** Python 3.12, FastAPI, psycopg2, Redis, RabbitMQ 3 (pika, aio-pika), WebSocket (uvicorn/websockets), Prometheus, Grafana, Docker Compose.

**Spec:** `docs/superpowers/specs/2026-12-07-online-feed-design.md`

## Global Constraints

- Ветка `hw-online-feed`; коммиты только в неё.
- Практические прогоны — на DockerHost по `.superpowers/remote-env.md` (локальный файл, НЕ коммитится). В README/отчёте/скриптах — только `localhost`-адреса.
- Перед каждым коммитом: `git diff --cached` прогнать через паттерны `.superpowers/hygiene-pattern.txt`; внутренние IP, SSH-имена, ключи, пути рабочего окружения в коммит не попадают. `.superpowers/` и `scripts/data/` в `.gitignore`.
- Существующие REST-контракты (`/login`, `/user/*`, `/friend/*`, `/post/*`, `/dialog/*`, `/perf/*`) не меняются; таблицы БД не добавляются/не меняются.
- `POST /post/create` возвращает JSON-строку с UUID поста.
- Payload WS-сообщения строго по asyncapi: `{"postId": str, "postText": str, "author_user_id": str}`.
- Материализация ленты — только в существующие («тёплые») ключи `feed:{uid}`, обрезка до 1000, как в прошлом ДЗ.
- Лабораторные креды: RabbitMQ `social/social`, Grafana `admin/admin`, Postgres `postgres/postgres` — уже принятая в проекте практика, фиксируется в README/отчёте.
- Python 3.12, зависимости пиннятся в `requirements.txt`; стиль проекта: синхронный psycopg2, параметризованные запросы, русские комментарии.
- `worker` и `ws` масштабируются (`--scale`), поэтому у них не должно быть `container_name`; образ общий с `app`, entrypoint разный.
- Все новые скрипты запускаются внутри контейнера `app`; для локального запуска вне Docker — дефолты `localhost`.

## Review Focus

1. **Брокер недоступен при создании поста.** Ожидание: 200, пост в БД, лента материализуется синхронным fallback, 5xx нет. Тест — сценарий `fallback` в `scripts/verify_ws.py` (Task 7) при остановленном rabbitmq.
2. **Позднее событие после update/delete поста.** Ожидание: воркер перечитывает БД, старый текст не перезаписывает новый, удалённый пост не воскресает. Тест — `scenario_stale_event_update`/`scenario_stale_event_delete` в `scripts/verify_feed.py` (Task 8).
3. **Пользователь offline / нет подписанных вкладок.** Ожидание: publish в `ws.events` без очередей молча отбрасывается, ошибок нет; после реконнекта лента догоняется через REST. Тест — `offline` сценарий в `verify_ws.py` (Task 7).
4. **Две вкладки одного пользователя.** Ожидание: каждая получает событие (очередь на соединение). Тест — `multi_tab` в `verify_ws.py` (Task 7).
5. **Невалидный/просроченный токен на WS.** Ожидание: handshake отклоняется, подписки и потребителя нет. Тест — unit в `tests/test_ws_gateway.py` (Task 5) и `auth` сценарий в `verify_ws.py` (Task 7).

---

### Task 1: Общий модуль RabbitMQ (`mq.py`)

**Files:**
- Create: `mq.py`
- Test: `tests/test_feed_async.py`

**Interfaces:**
- Produces: `RABBITMQ_URL`, `POSTS_EXCHANGE="posts"`, `WS_EXCHANGE="ws.events"`, `MATERIALIZE_QUEUE="feed.materialize"`, `FANOUT_QUEUE="feed.fanout"`, `DEAD_QUEUE="feed.dead"`, `RK_POST_CREATED="post.created"`, `RK_POST_FANOUT="post.fanout"`.
- Produces: `ws_routing_key(user_id: int) -> str`; `split_chunks(items: list, size: int) -> list[list]`; `ws_payload(post: dict) -> dict`; `connect(url: str = RABBITMQ_URL) -> pika.BlockingConnection`; `declare_topology(channel) -> None`; `publish_json(channel, exchange: str, routing_key: str, payload: dict, mandatory: bool = False) -> None`; `publish_ws_event(channel, post: dict, user_id: int) -> None`; `publish_post_created(post_id: str, text: str, author_user_id: int) -> bool`.
- `ws_payload` принимает post с ключами `id`, `text`, `author_user_id` (int или str) и возвращает asyncapi-форму.

- [x] **Step 1: Написать падающие тесты чистых функций**

```python
# tests/test_feed_async.py
from mq import ws_routing_key, split_chunks, ws_payload

def test_ws_routing_key():
    assert ws_routing_key(42) == "post.42"

def test_split_chunks_even_and_remainder():
    assert split_chunks([1, 2, 3, 4, 5], 2) == [[1, 2], [3, 4], [5]]

def test_split_chunks_empty():
    assert split_chunks([], 100) == []

def test_ws_payload_asyncapi_shape():
    assert ws_payload({"id": "p-1", "text": "hi", "author_user_id": 7}) == {
        "postId": "p-1", "postText": "hi", "author_user_id": "7"
    }
```

- [x] **Step 2: Запустить тесты — убедиться, что падают**

Run: `venv\Scripts\python.exe -m pytest tests/test_feed_async.py -v`
Expected: FAIL (`ModuleNotFoundError: No module named 'mq'`).

- [x] **Step 3: Реализовать `mq.py`**

Константы/функции из Interfaces. `declare_topology` объявляет durable topic-exchanges `posts` и `ws.events`, durable-очереди `MATERIALIZE_QUEUE` (bind `RK_POST_CREATED`), `FANOUT_QUEUE` (bind `RK_POST_FANOUT`), `DEAD_QUEUE` (без биндинга) — обычные durable-очереди без extra-аргументов. `connect` — `pika.BlockingConnection(pika.URLParameters(url))` с `heartbeat=30`, `blocked_connection_timeout=5`, `socket_timeout=5`. `publish_json` — `basic_publish` с `delivery_mode=2` и `mandatory`. `publish_post_created` использует потоколокальный кэш соединения/канала (`threading.local`), `confirm_delivery()`, при `AMQPError`/`UnroutableError`/`NackError` логирует и возвращает `False`; топологию объявляет при создании канала. `publish_ws_event` — `publish_json(channel, WS_EXCHANGE, ws_routing_key(user_id), ws_payload(post))`.

- [x] **Step 4: Добавить тест отказа брокера**

```python
def test_publish_post_created_false_when_broker_unreachable(monkeypatch):
    import pika, mq
    def boom(*a, **kw):
        raise pika.exceptions.AMQPConnectionError("no broker")
    monkeypatch.setattr(mq, "_get_channel", boom)
    assert mq.publish_post_created("p", "t", 1) is False
```

Вынести создание канала в `_get_channel()` (потоколокальный), чтобы тест мог его подменить.

- [x] **Step 5: Установить зависимости и прогнать тесты**

Run:
```powershell
venv\Scripts\pip.exe install pika==1.3.2 aio-pika==9.5.7 websockets==15.0.1 prometheus-client==0.21.1
venv\Scripts\python.exe -m pytest tests/test_feed_async.py -v
```
Expected: все PASS.

- [x] **Step 6: Commit**

```bash
git add mq.py tests/test_feed_async.py
git commit -m "feat: add shared RabbitMQ topology and publisher"
```

---

### Task 2: Строгая материализация поста в `feed_cache`

**Files:**
- Modify: `feed_cache.py`
- Test: `tests/test_feed_async.py`

**Interfaces:**
- Produces: `materialize_post(post: dict, friend_ids: list) -> None` — пишет тело `post:{id}` и делает ZADD в существующие `feed:{uid}` (Lua `_ZADD_WARM_LUA`), **поднимает** `redis.RedisError`, в отличие от best-effort функций.

- [x] **Step 1: Написать падающий тест на проброс ошибки Redis**

```python
def test_materialize_post_raises_redis_error(monkeypatch):
    import redis, feed_cache
    class Boom:
        def set(self, *a, **kw): raise redis.RedisError("down")
    monkeypatch.setattr(feed_cache, "get_redis", lambda: Boom())
    try:
        feed_cache.materialize_post({"id": "p", "text": "t", "author_user_id": "1"}, [2])
    except redis.RedisError:
        pass
    else:
        raise AssertionError("RedisError должен пробрасываться")
```

- [x] **Step 2: Запустить — FAIL (`materialize_post` отсутствует)**

Run: `venv\Scripts\python.exe -m pytest tests/test_feed_async.py::test_materialize_post_raises_redis_error -v`

- [x] **Step 3: Реализовать `materialize_post`**

```python
def materialize_post(post: dict, friend_ids: list) -> None:
    if not friend_ids:
        return
    get_redis().set(_post_key(post['id']), json.dumps(post, ensure_ascii=False))
    _zadd_warm([_feed_key(u) for u in friend_ids], {post['id']: post['seq']})
```

`post` должен содержать `seq`; API в сообщении seq не передаёт, воркер добавляет его из БД. Существующие функции не менять.

- [x] **Step 4: Прогнать весь файл тестов**

Run: `venv\Scripts\python.exe -m pytest tests/test_feed_async.py -v`
Expected: PASS.

- [x] **Step 5: Commit**

```bash
git add feed_cache.py tests/test_feed_async.py
git commit -m "feat: add strict feed materialization for worker"
```

---

### Task 3: API публикует в очередь и откатывается на sync fan-out

**Files:**
- Modify: `main.py` (create_post, импорты, `/metrics`)
- Modify: `requirements.txt`
- Test: `tests/test_feed_async.py`

**Interfaces:**
- Produces: `main.publish_or_fanout(cursor, post: dict, seq: int) -> None` — post содержит `id`, `text`, `author_user_id` (int); при успешной публикации в очередь ничего больше не делает, иначе делает `feed_cache.cache_post`, читает друзей и `feed_cache.fanout_post`.
- Produces: `GET /metrics` (prometheus text) с `feed_posts_created_total`, `feed_publish_fallback_total`, `feed_publish_seconds`.

- [x] **Step 1: Написать падающие тесты обоих путей**

```python
class _Cur:
    def __init__(self): self.executed = []
    def execute(self, sql, params=()): self.executed.append((sql, params))
    def fetchall(self): return [{"friend_id": 2}, {"friend_id": 3}]

def test_publish_or_fanout_queued(monkeypatch):
    import main
    calls = []
    monkeypatch.setattr(main.mq, "publish_post_created", lambda *a: True)
    monkeypatch.setattr(main.feed_cache, "cache_post", lambda p: calls.append("cache"))
    main.publish_or_fanout(_Cur(), {"id": "p", "text": "t", "author_user_id": 1}, 10)
    assert calls == []

def test_publish_or_fanout_fallback(monkeypatch):
    import main
    calls = []
    monkeypatch.setattr(main.mq, "publish_post_created", lambda *a: False)
    monkeypatch.setattr(main.feed_cache, "cache_post", lambda p: calls.append(("cache", p["id"])))
    monkeypatch.setattr(main.feed_cache, "fanout_post", lambda pid, seq, ids: calls.append(("fanout", pid, ids)))
    main.publish_or_fanout(_Cur(), {"id": "p", "text": "t", "author_user_id": 1}, 10)
    assert ("cache", "p") in calls and ("fanout", "p", [2, 3]) in calls
```

- [x] **Step 2: Запустить — FAIL (`publish_or_fanout` отсутствует)**

Run: `venv\Scripts\python.exe -m pytest tests/test_feed_async.py -v`

- [x] **Step 3: Перестроить `create_post` и добавить метрики**

- В `create_post` после `conn.commit()`: `post = {...}; publish_or_fanout(cursor, post, seq);` и инкремент `feed_posts_created_total`.
- `publish_or_fanout`: `mq.publish_post_created(post["id"], post["text"], post["author_user_id"])`; при `False` — `feed_publish_fallback_total.inc()`, `feed_cache.cache_post(post)`, `SELECT friend_id FROM friends WHERE user_id=%s`, `feed_cache.fanout_post(post["id"], seq, friend_ids)`.
- Публикацию замерять `feed_publish_seconds.observe(...)`.
- `@app.get("/metrics")` → `Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)`.
- В `requirements.txt` добавить `pika==1.3.2`, `aio-pika==9.5.7`, `websockets==15.0.1`, `prometheus-client==0.21.1` (пины те же, что в Task 1).

- [x] **Step 4: Прогнать тесты и проверку импорта**

Run:
```powershell
venv\Scripts\python.exe -m pytest tests/test_feed_async.py -v
venv\Scripts\python.exe -c "import main; print('ok')"
```
Expected: PASS, `ok`.

- [x] **Step 5: Commit**

```bash
git add main.py requirements.txt tests/test_feed_async.py
git commit -m "feat: publish post events to RabbitMQ with sync fallback"
```

---

### Task 4: Воркер отложенной материализации и chunked fan-out

**Files:**
- Create: `feed_worker.py`
- Test: `tests/test_feed_async.py`

**Interfaces:**
- Produces: `chunking_needed(friend_count: int, threshold: int) -> bool`; `FEED_CELEBRITY_THRESHOLD = int(os.getenv("FEED_CELEBRITY_THRESHOLD", "500"))`; `FEED_CHUNK_SIZE = int(os.getenv("FEED_CHUNK_SIZE", "100"))`; `MQ_MAX_RETRIES = int(os.getenv("MQ_MAX_RETRIES", "5"))`.
- Handler'ы: `handle_materialize(channel, method, properties, body)`; `handle_fanout(channel, method, properties, body)`; обе подтверждают сообщения вручную.
- Метрики: `feed_posts_processed_total`, `feed_fanout_chunks_total`, `feed_materialize_seconds`, `feed_redis_errors_total`, `feed_ws_events_published_total`, `feed_retries_total`; HTTP-сервер `prometheus_client` на `WORKER_METRICS_PORT` (env, default 9101).

- [x] **Step 1: Написать падающий тест порога**

```python
def test_chunking_needed():
    from feed_worker import chunking_needed
    assert chunking_needed(500, 500) is False
    assert chunking_needed(501, 500) is True
```

- [x] **Step 2: Запустить — FAIL**

Run: `venv\Scripts\python.exe -m pytest tests/test_feed_async.py::test_chunking_needed -v`

- [x] **Step 3: Реализовать `feed_worker.py`**

- `main()`: `start_http_server(WORKER_METRICS_PORT)`, цикл реконнекта (backoff 1→30 c), `connect`, `channel`, `basic_qos(prefetch_count=FEED_WORKER_PREFETCH)` (env default 10), `declare_topology`, два `basic_consume` (materialize и fanout), `start_consuming`.
- `handle_materialize`: JSON → `SELECT id::text, text, author_user_id, seq FROM posts WHERE id=%s`; нет поста → ack. `SELECT friend_id FROM friends WHERE user_id=%s`. Если `chunking_needed`: `split_chunks(friend_ids, FEED_CHUNK_SIZE)` → для каждого чанка `publish_json(channel, POSTS_EXCHANGE, RK_POST_FANOUT, {...})`, `feed_fanout_chunks_total.inc()`; ack. Иначе `_materialize_and_notify(...)`; ack.
- `_materialize_and_notify(channel, post, friend_ids)`: `feed_cache.materialize_post(post, friend_ids)` (внутри `feed_materialize_seconds`), затем по одному `publish_ws_event` на друга, `feed_ws_events_published_total.inc(len(friend_ids))`, `feed_posts_processed_total.inc()`.
- `handle_fanout`: JSON, перечитать пост из БД (нет → ack), `SELECT user_id FROM friends WHERE user_id = ANY(%s) AND friend_id = %s` (перепроверка дружбы), `_materialize_and_notify`; ack.
- Ошибки: `redis.RedisError` → `feed_redis_errors_total.inc()`, `_retry_or_dead(...)`; прочие исключения → логировать и `_retry_or_dead`. `_retry_or_dead`: взять `x-retry` из `properties.headers`; если `< MQ_MAX_RETRIES` — опубликовать тело в исходную очередь через default exchange (`publish_json(channel, "", queue_name, payload)`) с `x-retry+1`, ack; иначе опубликовать в `DEAD_QUEUE` (тоже через default exchange), ack. Учесть, что `publish_json` при ошибке брокера кинет исключение — тогда `basic_nack(requeue=True)`.

- [x] **Step 4: Прогнать тесты и импорт**

Run:
```powershell
venv\Scripts\python.exe -m pytest tests/test_feed_async.py -v
venv\Scripts\python.exe -c "import feed_worker; print('ok')"
```
Expected: PASS, `ok`.

- [x] **Step 5: Commit**

```bash
git add feed_worker.py tests/test_feed_async.py
git commit -m "feat: add deferred feed materialization worker with celebrity chunking"
```

---

### Task 5: WebSocket-гейтвей

**Files:**
- Create: `ws_gateway.py`
- Test: `tests/test_ws_gateway.py`

**Interfaces:**
- Produces: `decode_token(token: str) -> int | None` — JWT HS256, требует claim `uid`; `instance_name() -> str` (env `WS_INSTANCE_NAME` или `socket.gethostname()`); FastAPI `app` с `GET /metrics` и WebSocket `GET /post/feed/posted`.
- Поведение: handshake с `Authorization: Bearer <token>`; нет/битый токен → `websocket.close(code=4401)` до `accept()`; на accept — заголовок `X-WS-Instance`; на соединение — exclusive auto-delete очередь, bind `ws.events` по `ws_routing_key(uid)`, consume, каждое сообщение → `send_text`; на disconnect — cancel consumer.
- Метрики: `ws_active_connections`, `ws_connections_total`, `ws_events_sent_total`, `ws_auth_failures_total`.

- [x] **Step 1: Написать падающие тесты декодирования токена**

```python
from auth import create_access_token

def test_decode_token_ok():
    from ws_gateway import decode_token
    assert decode_token(create_access_token({"sub": "u", "uid": 7})) == 7

def test_decode_token_without_uid():
    from ws_gateway import decode_token
    assert decode_token(create_access_token({"sub": "u"})) is None

def test_decode_token_garbage():
    from ws_gateway import decode_token
    assert decode_token("not-a-jwt") is None
```

- [x] **Step 2: Запустить — FAIL**

Run: `venv\Scripts\python.exe -m pytest tests/test_ws_gateway.py -v`

- [x] **Step 3: Реализовать `ws_gateway.py`**

- Токен — только из заголовка `Authorization` (без query-параметра: спека — bearer).
- RabbitMQ: один `aio_pika.connect_robust(RABBITMQ_URL)` на процесс (lazy, с локом), exchange `ws.events` (passive=False, durable=True); очередь `declare_queue(exclusive=True, auto_delete=True)`, `bind(exchange, routing_key=ws_routing_key(uid))`; `consume(callback)`.
- Callback отправляет `message.body.decode()` в сокет и `message.ack()`; при ошибке отправки — `message.nack(requeue=False)` (событие не должно крутиться).
- `/metrics` — `prometheus_client.generate_latest`.
- `uvicorn` запускается командой compose; в `__main__` — `uvicorn.run(app, host="0.0.0.0", port=8000)`.
- Метрики: gauge +1/-1 на connect/disconnect, counters.

- [x] **Step 4: Прогнать тесты и импорт**

Run:
```powershell
venv\Scripts\python.exe -m pytest tests/test_ws_gateway.py -v
venv\Scripts\python.exe -c "import ws_gateway; print('ok')"
```
Expected: PASS, `ok`.

- [x] **Step 5: Commit**

```bash
git add ws_gateway.py tests/test_ws_gateway.py
git commit -m "feat: add scalable WebSocket gateway with per-connection queues"
```

---

### Task 6: Docker Compose, RabbitMQ, Prometheus и Grafana

**Files:**
- Modify: `docker-compose.yml`
- Create: `monitoring/prometheus.online-feed.yml`
- Create: `monitoring/rabbitmq/enabled_plugins`
- Create: `monitoring/grafana/dashboards/online-feed.json`
- Modify: `requirements.txt` (если пины ещё не добавлены)

**Interfaces:**
- Сервисы: `rabbitmq` (образ `rabbitmq:3-management`, env `RABBITMQ_DEFAULT_USER=social`, `RABBITMQ_DEFAULT_PASS=social`, порты 5672/15672/15692, volume, healthcheck), `worker` (`python feed_worker.py`), `ws` (`uvicorn ws_gateway:app --host 0.0.0.0 --port 8000`, порты `8001-8003:8000`), `prometheus` и `grafana` (профиль `monitoring`).
- `name: social` в корне compose; у `worker`/`ws` нет `container_name`.
- `app` env: `RABBITMQ_URL=amqp://social:social@rabbitmq:5672/`.
- Prometheus: job'ы `rabbitmq` (`rabbitmq:15692`), `app` (`app:8000`), `worker` (dns_sd `worker`, port 9101, `refresh_interval: 5s`), `ws` (dns_sd `ws`, port 8000, path `/metrics`, `refresh_interval: 5s`) — чтобы реплики, добавленные через `--scale`, появлялись в targets без долгой задержки.
- Grafana dashboard uid `online-feed`, панели: глубина очередей (`rabbitmq_queue_messages{queue=~"feed.*"}`), consumers, publish/deliver rate (`rabbitmq_queue_messages_published_total`/`_delivered_total`), `rate(feed_posts_processed_total[1m])`, p95 `feed_materialize_seconds`, `ws_active_connections` по instance, `rate(ws_events_sent_total[1m])`, `rate(feed_posts_created_total[1m])`, `rate(feed_redis_errors_total[1m])`.

- [x] **Step 1: Обновить compose и конфиги**

Написать файлы. `rabbitmq` монтирует `./monitoring/rabbitmq/enabled_plugins:/etc/rabbitmq/enabled_plugins:ro`; prometheus — `./monitoring/prometheus.online-feed.yml:/etc/prometheus/prometheus.yml:ro`, named volume `prometheus_data`; grafana — существующие `./monitoring/grafana/provisioning` и `./monitoring/grafana/dashboards`, named volume `grafana_data`, env `GF_SECURITY_ADMIN_PASSWORD: admin`, порт 3000. Healthcheck RabbitMQ: `rabbitmq-diagnostics -q ping`. `app` зависит от healthy rabbitmq, worker/ws — тоже; prometheus/grafana — от rabbitmq/app.

- [x] **Step 2: Синхронизировать на DockerHost и проверить конфиг**

```powershell
scp mq.py feed_worker.py ws_gateway.py main.py requirements.txt docker-compose.yml <docker-host>:<project-dir>/
scp -r monitoring <docker-host>:<project-dir>/
ssh <docker-host> "cd <project-dir> && docker compose config -q"
```
Expected: без вывода (валидно).

- [x] **Step 3: Поднять стек (с мониторингом)**

```powershell
ssh <docker-host> "cd <project-dir> && docker compose --profile monitoring up -d --build"
ssh <docker-host> "cd <project-dir> && docker compose ps"
```
Expected: `db`, `redis`, `rabbitmq`, `app`, `worker`, `ws`, `prometheus`, `grafana` — running/healthy.

- [x] **Step 4: Проверить топологию и цели Prometheus**

```powershell
ssh <docker-host> "cd <project-dir> && curl -s -u social:social http://localhost:15672/api/queues | head -c 500"
ssh <docker-host> "cd <project-dir> && docker compose exec -T app python -c \"import httpx; print(httpx.get('http://prometheus:9090/api/v1/targets', timeout=5).text[:1000])\""
```
Expected: в списке очередей `feed.materialize`, `feed.fanout`, `feed.dead`; targets `rabbitmq`, `app`, `worker`, `ws` — `up`.

- [x] **Step 5: Проверить дашборд Grafana через API**

```powershell
ssh <docker-host> "cd <project-dir> && docker compose exec -T app python -c \"import httpx; print(httpx.get('http://grafana:3000/api/dashboards/uid/online-feed', auth=('admin','admin'), timeout=5).text[:300])\""
```
Expected: JSON с `"uid":"online-feed"`.

- [x] **Step 6: Commit**

```bash
git add docker-compose.yml monitoring/prometheus.online-feed.yml monitoring/rabbitmq/enabled_plugins monitoring/grafana/dashboards/online-feed.json requirements.txt
git commit -m "feat: add RabbitMQ, worker, WebSocket and monitoring to compose"
```

---

### Task 7: Сквозная проверка WebSocket (`scripts/verify_ws.py`)

**Files:**
- Create: `scripts/verify_ws.py`

**Interfaces:**
- CLI/env: `API_URL` (default `http://localhost:8000`), `WS_URL` (default `ws://ws:8000`), `WS_URLS` — запятая-разделённый список для multi-instance.
- Клиенты: httpx + `websockets` (asyncio).
- Сценарии: `targeted_delivery` (B/C получают, D нет), `multi_tab` (два соединения B — оба получают), `offline_reconnect` (B закрыт на момент поста, после реконнекта события нет, REST-лента содержит пост), `invalid_token` (handshake закрыт), `fallback` (флаг `--expect-fallback`: пост создаётся при остановленном брокере, возвращается 200, лента материализуется синхронным fallback; WS-сценарии в этом режиме пропускаются).

- [x] **Step 1: Написать скрипт**

Общая последовательность: регистрация/логин, дружбы, открытие сокетов, создание поста, `asyncio.wait_for(ws.recv(), timeout=...)`, проверка payload, поллинг REST-ленты до появления поста. Ожидание отсутствия события — `asyncio.wait_for(recv, timeout=2)` с ожидаемым `TimeoutError`. Для handshake с плохим токеном ожидать `websockets.exceptions.InvalidStatus`/`ConnectionClosed`. PASS/FAIL по сценариям, exit 1 при FAIL.

- [x] **Step 2: Прогнать на стенде (после Task 6)**

```powershell
scp scripts/verify_ws.py <docker-host>:<project-dir>/scripts/
ssh <docker-host> "cd <project-dir> && docker compose exec -T app python scripts/verify_ws.py"
```
Expected: все сценарии PASS.

- [x] **Step 3: Проверить fallback брокера**

```powershell
ssh <docker-host> "cd <project-dir> && docker compose stop rabbitmq"
ssh <docker-host> "cd <project-dir> && docker compose exec -T app python scripts/verify_ws.py --expect-fallback"
ssh <docker-host> "cd <project-dir> && docker compose start rabbitmq"
```
Expected: `fallback` PASS (пост создан, лента обновлена синхронным fan-out). Примечание: `app` переподключится к брокеру лениво при следующей публикации.

- [x] **Step 4: Commit**

```bash
git add scripts/verify_ws.py
git commit -m "test: add end-to-end WebSocket delivery verification"
```

---

### Task 8: Адаптация `verify_feed.py` под отложенный fan-out + гонки

**Files:**
- Modify: `scripts/verify_feed.py`

**Interfaces:**
- Добавить `wait_feed(token: str, predicate, timeout: float = 10.0, query: str = "") -> list` — поллинг `GET /post/feed`, возвращает последний ответ; использовать во всех сценариях, где после `POST /post/create` сразу читается лента.
- Новые сценарии: `scenario_stale_event_update`, `scenario_stale_event_delete` — публикуют «позднее» событие через `mq.publish_post_created` с устаревшим текстом/удалённым id и проверяют, что воркер берёт состояние из БД.

- [x] **Step 1: Заменить прямые чтения ленты после create на `wait_feed`**

Затронуты: `scenario_feed_basic`, `scenario_feed_invalidation`, `scenario_cold_key`, `scenario_lazy_rebuild`, `scenario_rebuild_script`, `scenario_uuid_forms`, `scenario_delete_full_feed`, `scenario_unfriend_full_feed`. Пример: `feed = wait_feed(a_tok, lambda f: [p["id"] for p in f] == list(reversed(ids)))`.

- [x] **Step 2: Добавить сценарии гонок**

`scenario_stale_event_update`: A и B — друзья, B создаёт пост, A прогревает ленту; B делает update на «новый»; затем `mq.publish_post_created(post_id, "старый", b_id)` (имитация позднего события); `wait_feed` до появления поста и проверить текст «новый», а не «старый».

`scenario_stale_event_delete`: B создаёт пост, A прогревает; B удаляет пост; `mq.publish_post_created(post_id, "удалённый", b_id)`; подождать 3 с и убедиться, что поста нет в ленте A и `GET /post/get/{id}` → 404.

- [x] **Step 3: Прогнать на стенде**

```powershell
scp scripts/verify_feed.py <docker-host>:<project-dir>/scripts/
ssh <docker-host> "cd <project-dir> && docker compose exec -T app python scripts/verify_feed.py"
```
Expected: все 15 сценариев PASS (13 старых + 2 новых).

- [x] **Step 4: Commit**

```bash
git add scripts/verify_feed.py
git commit -m "test: adapt feed verification to deferred fan-out and stale events"
```

---

### Task 9: Замер chunked fan-out («Леди Гага») и график

**Files:**
- Create: `scripts/lady_gaga_fanout.py`
- Create: `scripts/plot_online_feed.py`

**Interfaces:**
- `lady_gaga_fanout.py` CLI: `--friends 3000`, `--worker-replicas N` (записывается в результат), `--timeout 120`, `--out scripts/data/lady_gaga.json`.
- Сценарий: bulk-создать селебрити и N друзей (общий bcrypt-хеш), двусторонние дружбы, прогреть ZSET `feed:{friend}` маркером, замерить время от `POST /post/create` до появления id поста во всех лентах (поллинг Redis), записать `{friends, elapsed_seconds, posts_per_second, worker_replicas}`.
- `plot_online_feed.py` CLI: `--lady-json-1`, `--lady-json-4`, `--ws-json-1`, `--ws-json-3`, `--outdir scripts/data/img/` — два PNG: время fan-out при 1/4 воркерах и WS-метрики при 1/3 инстансах.

- [x] **Step 1: Написать скрипты и локально проверить синтаксис**

Run: `venv\Scripts\python.exe -m py_compile scripts/lady_gaga_fanout.py scripts/plot_online_feed.py`
Expected: без ошибок.

- [x] **Step 2: Прогон с 1 воркером**

```powershell
ssh <docker-host> "cd <project-dir> && docker compose up -d --scale worker=1 worker"
ssh <docker-host> "cd <project-dir> && docker compose exec -T app python scripts/lady_gaga_fanout.py --friends 3000 --worker-replicas 1 --out scripts/data/lady_gaga_1.json"
```
Expected: JSON с `elapsed_seconds`; в Grafana всплеск `feed.fanout` и consumers=1.

- [x] **Step 3: Прогон с 4 воркерами**

```powershell
ssh <docker-host> "cd <project-dir> && docker compose up -d --scale worker=4 worker"
ssh <docker-host> "cd <project-dir> && docker compose exec -T app python scripts/lady_gaga_fanout.py --friends 3000 --worker-replicas 4 --out scripts/data/lady_gaga_4.json"
```
Expected: время меньше, чем при 1 воркере; в Grafana consumers=4, очередь `feed.fanout` разбирается быстрее. Скриншоты Grafana за время обоих прогонов сохранить локально в `docs/reports/img/`.

- [x] **Step 4: Построить график и забрать артефакты**

```powershell
ssh <docker-host> "cd <project-dir> && docker compose exec -T app python scripts/plot_online_feed.py --lady-json-1 scripts/data/lady_gaga_1.json --lady-json-4 scripts/data/lady_gaga_4.json --outdir scripts/data/img/"
scp <docker-host>:<project-dir>/scripts/data/img/lady_gaga.png docs/reports/img/
```

- [x] **Step 5: Commit**

```bash
git add scripts/lady_gaga_fanout.py scripts/plot_online_feed.py docs/reports/img/lady_gaga.png
git commit -m "feat: add celebrity fan-out benchmark and charts"
```

---

### Task 10: Замер масштабируемости WebSocket

**Files:**
- Create: `scripts/ws_load.py`
- Modify: `scripts/plot_online_feed.py` (добавить WS-режим)

**Interfaces:**
- CLI: `--targets social-ws-1:8000[,social-ws-2:8000,...]`, `--clients 300`, `--posts 3`, `--out scripts/data/ws_scaling.json`.
- Сценарий: bulk-создать клиентов и publisher (общий хеш), сделать их друзьями publisher, сгенерировать JWT локально (`auth.create_access_token`), распределить клиентов по targets, открыть WS, сделать `--posts` постов publisher'ом, собрать время доставки каждого события, выход `{replicas, clients, delivered, total_expected, connect_seconds, delivery_p95_ms, per_instance}`.

- [x] **Step 1: Написать скрипт**

Подключение — `websockets.asyncio.client.connect(uri, additional_headers={"Authorization": ...})`; после handshake имя инстанса брать из `ws.response.headers.get("X-WS-Instance")` (API websockets 15.x). Клиенты в одном asyncio-loop, приём с таймаутом; publisher создаёт посты через httpx. `per_instance` — счётчики соединений и доставок.

- [x] **Step 2: Прогон с 1 инстансом**

```powershell
ssh <docker-host> "cd <project-dir> && docker compose up -d --scale ws=1 ws"
ssh <docker-host> "cd <project-dir> && docker compose exec -T app python scripts/ws_load.py --targets social-ws-1:8000 --clients 300 --posts 3 --out scripts/data/ws_1.json"
```
Expected: JSON, `delivered == total_expected`; в Grafana `ws_active_connections` на одном instance; скриншот.

- [x] **Step 3: Прогон с 3 инстансами**

```powershell
ssh <docker-host> "cd <project-dir> && docker compose up -d --scale ws=3 ws"
ssh <docker-host> "cd <project-dir> && docker compose exec -T app python scripts/ws_load.py --targets social-ws-1:8000,social-ws-2:8000,social-ws-3:8000 --clients 300 --posts 3 --out scripts/data/ws_3.json"
```
Expected: `delivered == total_expected`, клиенты распределены по трём instance; время доставки/connect не хуже; в Grafana три линии `ws_active_connections`; скриншот.

- [x] **Step 4: График и артефакты**

```powershell
ssh <docker-host> "cd <project-dir> && docker compose exec -T app python scripts/plot_online_feed.py --ws-json-1 scripts/data/ws_1.json --ws-json-3 scripts/data/ws_3.json --outdir scripts/data/img/"
scp <docker-host>:<project-dir>/scripts/data/img/ws_scaling.png docs/reports/img/
```

- [x] **Step 5: Commit**

```bash
git add scripts/ws_load.py scripts/plot_online_feed.py docs/reports/img/ws_scaling.png
git commit -m "feat: add WebSocket scalability benchmark and chart"
```

---

### Task 11: README, отчёт, гигиена и финальная проверка

**Files:**
- Modify: `README.md`
- Create: `docs/reports/report_online_feed.md`
- Add: `docs/reports/img/*.png` (Grafana/скрипты)

- [x] **Step 1: Написать раздел README**

Новый раздел «ДЗ „Онлайн-обновление ленты" (WebSocket + RabbitMQ)»: запуск
`docker compose --profile monitoring up -d --build`; таблица портов (8000 API, 8001-8003 WS,
5672/15672 RabbitMQ, 9090 Prometheus, 3000 Grafana); формат WS-сообщения; команды
`verify_ws.py`, `verify_feed.py`, `lady_gaga_fanout.py`, `ws_load.py`; масштабирование
`--scale ws=3` / `--scale worker=4`; оговорка про лабораторные креды; ссылка на отчёт.

- [x] **Step 2: Написать отчёт**

`docs/reports/report_online_feed.md` по образцу прошлых отчётов: архитектура и схема потока;
топология RabbitMQ; формы сообщений; sequence create→worker→ws→client; таблица маршрутизации
(только целевые получатели); deferred materialization и warm-key-only; chunked fan-out и
«Леди Гага»; масштабируемость WS (1 vs 3 инстанса, график, распределение соединений); **процесс
масштабирования RabbitMQ** (кластер 3 узла, quorum-очереди, HAProxy/балансировка AMQP,
разнесение exchanges/queues, мониторинг глубины очередей и consumer lag, партиционирование
exchange); Prometheus/Grafana (скриншоты дашборда: очереди, обработка, WS-соединения);
ограничения (at-least-once, отсутствие строгого порядка, offline-события не сохраняются).
Все адреса — localhost.

- [x] **Step 3: Собрать скриншоты Grafana в отчёт**

Туннель и браузер локально (на скриншотах только localhost):
```powershell
ssh -L 3000:localhost:3000 <docker-host>
```
Открыть `http://localhost:3000` (admin/admin), дашборд Online feed: снимки во время verify_ws,
fan-out 1/4 воркера, WS 1/3 инстанса. PNG сохранить в `docs/reports/img/`.

- [x] **Step 4: Гигиена коммита**

```powershell
git diff --cached --name-only
git diff --cached | Select-String -Pattern (Get-Content .superpowers/hygiene-pattern.txt)
```
Expected: пустой второй вывод; в staged нет `.superpowers/`, `scripts/data/`, внутренних IP/ключей.

- [x] **Step 5: Финальный полный прогон**

```powershell
ssh <docker-host> "cd <project-dir> && docker compose --profile monitoring up -d --build"
ssh <docker-host> "cd <project-dir> && docker compose exec -T app python scripts/verify_feed.py"
ssh <docker-host> "cd <project-dir> && docker compose exec -T app python scripts/verify_ws.py"
```
Expected: все PASS.

- [x] **Step 6: Коммит документации**

```bash
git add README.md docs/reports/report_online_feed.md docs/reports/img/
git commit -m "docs: describe online feed homework and results"
```

- [x] **Step 7: Ревью всей ветки**

Native-режим: после завершения вызвать свежего ревьюера на весь diff `dev..hw-online-feed`; устранить критичные замечания, повторить затронутые проверки, при необходимости — финальный коммит.
