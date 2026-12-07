# -*- coding: utf-8 -*-
"""Сквозная верификация ДЗ «Лента постов от друзей».

Запуск внутри контейнера приложения:
    docker compose exec app python scripts/verify_feed.py

Сценарии выполняются по порядку, каждый создаёт своих пользователей
(уникальный uuid-суффикс, повторные прогоны не конфликтуют).
PASS/FAIL по каждому сценарию, exit 1 при любом FAIL.
"""
import os
import subprocess
import sys
import time
import traceback
import uuid

import httpx
from jose import jwt

# Скрипт лежит в scripts/, модули приложения — в корне /app.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from auth import SECRET_KEY, ALGORITHM
from database import get_db_connection, put_db_connection

BASE_URL = os.getenv("BASE_URL", "http://localhost:8000")
PASSWORD = "testpass123"
client = httpx.Client(base_url=BASE_URL, timeout=30)


def register(suffix: str):
    """Создать анкету и вернуть (user_id, token)."""
    username = f"feedtest_{suffix}"
    r = client.post("/user/register", json={
        "username": username, "password": PASSWORD,
        "first_name": "Тест", "last_name": "Тестов",
        "birth_date": "1990-01-01", "gender": "male",
        "interests": "тесты", "city": "Москва",
    })
    assert r.status_code == 201, f"register: {r.status_code} {r.text}"
    user_id = r.json()["id"]
    return user_id, login(username, PASSWORD)


def login(username: str, password: str) -> str:
    r = client.post("/login", data={"username": username, "password": password})
    assert r.status_code == 200, f"login: {r.status_code} {r.text}"
    return r.json()["access_token"]


def auth(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


def db_rows(sql: str, params: tuple = ()):
    """Эталонные данные напрямую из БД (мастер)."""
    conn = get_db_connection()
    cur = conn.cursor()
    try:
        cur.execute(sql, params)
        return cur.fetchall()
    finally:
        cur.close()
        put_db_connection(conn)


def friendship_rows(a_id: int, b_id: int) -> int:
    rows = db_rows(
        "SELECT count(*) AS n FROM friends "
        "WHERE (user_id=%s AND friend_id=%s) OR (user_id=%s AND friend_id=%s)",
        (a_id, b_id, b_id, a_id),
    )
    return rows[0]["n"]


# --- Сценарии ---------------------------------------------------------------

def scenario_friends():
    s = uuid.uuid4().hex[:8]
    a_id, a_tok = register(f"a_{s}")
    b_id, b_tok = register(f"b_{s}")

    r = client.put(f"/friend/add/{b_id}", headers=auth(a_tok))
    assert r.status_code == 200, f"add: {r.status_code} {r.text}"
    r = client.put(f"/friend/add/{b_id}", headers=auth(a_tok))
    assert r.status_code == 200, "повторный add должен быть idempotent"
    assert friendship_rows(a_id, b_id) == 2, "дружба хранится двумя строками"

    # Алиас /friend/set из актуальной спеки Otus — тот же обработчик.
    r = client.put(f"/friend/set/{b_id}", headers=auth(a_tok))
    assert r.status_code == 200, f"set alias: {r.status_code} {r.text}"

    r = client.put(f"/friend/add/{a_id}", headers=auth(a_tok))
    assert r.status_code == 400, "добавление себя -> 400"
    r = client.put("/friend/add/999999999", headers=auth(a_tok))
    assert r.status_code == 404, "несуществующий пользователь -> 404"

    r = client.put(f"/friend/delete/{b_id}", headers=auth(a_tok))
    assert r.status_code == 200, f"delete: {r.status_code} {r.text}"
    assert friendship_rows(a_id, b_id) == 0, "обе строки дружбы удалены"
    r = client.put(f"/friend/delete/{b_id}", headers=auth(a_tok))
    assert r.status_code == 200, "повторный delete idempotent"


def scenario_posts_crud():
    s = uuid.uuid4().hex[:8]
    a_id, a_tok = register(f"a_{s}")
    b_id, b_tok = register(f"b_{s}")

    r = client.post("/post/create", json={"text": "привет"}, headers=auth(a_tok))
    assert r.status_code == 200, f"create: {r.status_code} {r.text}"
    post_id = r.json()
    assert isinstance(post_id, str), "ответ create — JSON-строка с id (спека)"
    uuid.UUID(post_id)  # валидный UUID

    r = client.get(f"/post/get/{post_id}", headers=auth(a_tok))
    assert r.status_code == 200, f"get: {r.status_code} {r.text}"
    body = r.json()
    assert body["id"] == post_id
    assert body["text"] == "привет"
    assert body["author_user_id"] == str(a_id), "author_user_id — строка"

    r = client.put("/post/update", json={"id": post_id, "text": "взлом"}, headers=auth(b_tok))
    assert r.status_code == 403, "update чужого поста -> 403"
    r = client.put("/post/update", json={"id": post_id, "text": "обновлено"}, headers=auth(a_tok))
    assert r.status_code == 200, f"update: {r.status_code} {r.text}"
    r = client.get(f"/post/get/{post_id}", headers=auth(a_tok))
    assert r.json()["text"] == "обновлено"
    r = client.put("/post/update", json={"id": str(uuid.uuid4()), "text": "x"}, headers=auth(a_tok))
    assert r.status_code == 404, "update несуществующего -> 404"

    r = client.put(f"/post/delete/{post_id}", headers=auth(b_tok))
    assert r.status_code == 403, "delete чужого поста -> 403"
    r = client.put(f"/post/delete/{post_id}", headers=auth(a_tok))
    assert r.status_code == 200, f"delete: {r.status_code} {r.text}"
    r = client.get(f"/post/get/{post_id}", headers=auth(a_tok))
    assert r.status_code == 404, "get удалённого -> 404"
    r = client.put(f"/post/delete/{post_id}", headers=auth(a_tok))
    assert r.status_code == 404, "повторный delete -> 404"


def scenario_old_token():
    """Токен без claim uid (выдан до ДЗ) — fallback username -> id."""
    s = uuid.uuid4().hex[:8]
    username = f"feedtest_old_{s}"
    client.post("/user/register", json={
        "username": username, "password": PASSWORD,
        "first_name": "Тест", "last_name": "Тестов",
        "birth_date": "1990-01-01", "gender": "male",
    })
    old_token = jwt.encode({"sub": username}, SECRET_KEY, algorithm=ALGORITHM)
    r = client.post("/post/create", json={"text": "старый токен"}, headers=auth(old_token))
    assert r.status_code == 200, f"old token create: {r.status_code} {r.text}"


def _make_post(token: str, text: str) -> str:
    r = client.post("/post/create", json={"text": text}, headers=auth(token))
    assert r.status_code == 200, f"create: {r.status_code} {r.text}"
    return r.json()


def _feed(token: str, query: str = "") -> list:
    r = client.get(f"/post/feed{query}", headers=auth(token))
    assert r.status_code == 200, f"feed: {r.status_code} {r.text}"
    return r.json()


def _wait_feed(token: str, predicate, timeout: float = 10.0, query: str = "") -> list:
    """Отложенная материализация (ДЗ «Онлайн-обновление»): поллинг ленты
    до выполнения условия; по таймауту возвращается последний ответ."""
    deadline = time.monotonic() + timeout
    while True:
        feed = _feed(token, query)
        if predicate(feed):
            return feed
        if time.monotonic() > deadline:
            return feed
        time.sleep(0.2)


def scenario_feed_basic():
    s = uuid.uuid4().hex[:8]
    a_id, a_tok = register(f"a_{s}")
    b_id, b_tok = register(f"b_{s}")
    c_id, c_tok = register(f"c_{s}")
    assert client.put(f"/friend/add/{b_id}", headers=auth(a_tok)).status_code == 200
    assert client.put(f"/friend/add/{c_id}", headers=auth(b_tok)).status_code == 200

    ids = [_make_post(b_tok, f"пост B {i}") for i in range(3)]
    own_id = _make_post(a_tok, "пост A")

    feed = _wait_feed(a_tok, lambda f: [p["id"] for p in f] == list(reversed(ids)))
    assert [p["id"] for p in feed] == list(reversed(ids)), "новые сверху, только посты друга"
    assert all(p["author_user_id"] == str(b_id) for p in feed)
    assert own_id not in [p["id"] for p in feed], "свои посты в свою ленту не попадают"

    feed_c = _wait_feed(c_tok, lambda f: [p["id"] for p in f] == list(reversed(ids)))
    assert [p["id"] for p in feed_c] == list(reversed(ids)), "лента C содержит посты B"

    page = _feed(a_tok, "?offset=1&limit=1")
    assert [p["id"] for p in page] == [ids[1]], "offset/limit"
    r = client.get("/post/feed?limit=0", headers=auth(a_tok))
    assert r.status_code == 422, "limit=0 -> 422"


def scenario_feed_invalidation():
    s = uuid.uuid4().hex[:8]
    a_id, a_tok = register(f"a_{s}")
    b_id, b_tok = register(f"b_{s}")
    c_id, c_tok = register(f"c_{s}")
    assert client.put(f"/friend/add/{b_id}", headers=auth(a_tok)).status_code == 200
    assert client.put(f"/friend/add/{c_id}", headers=auth(b_tok)).status_code == 200

    p1 = _make_post(b_tok, "оригинал")
    p2 = _make_post(b_tok, "второй")
    _wait_feed(a_tok, lambda f: {p["id"] for p in f} == {p1, p2})  # прогрев ленты A

    # update: новый текст виден в ленте сразу
    r = client.put("/post/update", json={"id": p1, "text": "изменено"}, headers=auth(b_tok))
    assert r.status_code == 200
    feed = _feed(a_tok)
    texts = {p["id"]: p["text"] for p in feed}
    assert texts[p1] == "изменено", "инвалидация тела поста после update"

    # delete: пост исчезает из лент всех друзей
    r = client.put(f"/post/delete/{p2}", headers=auth(b_tok))
    assert r.status_code == 200
    assert p2 not in {p["id"] for p in _feed(a_tok)}, "delete не инвалидировал ленту A"
    assert p2 not in {p["id"] for p in _feed(c_tok)}, "delete не инвалидировал ленту C"

    # unfriend: посты бывшего друга исчезают из моей ленты, у других остаются
    r = client.put(f"/friend/delete/{b_id}", headers=auth(a_tok))
    assert r.status_code == 200
    assert _feed(a_tok) == [], "после unfriend лента A пуста"
    assert p1 in {p["id"] for p in _feed(c_tok)}, "у C посты B остались"


def scenario_cold_key():
    """Fan-out в холодный ключ не создаёт частичную ленту (Review Focus #1)."""
    from feed_cache import get_redis  # ленивый импорт: модуль появляется в Task 3

    s = uuid.uuid4().hex[:8]
    a_id, a_tok = register(f"a_{s}")
    b_id, b_tok = register(f"b_{s}")
    assert client.put(f"/friend/add/{b_id}", headers=auth(a_tok)).status_code == 200

    p1 = _make_post(b_tok, "первый")
    p2 = _make_post(b_tok, "второй")
    assert len(_feed(a_tok)) == 2  # лента A прогрета

    get_redis().flushdb()  # полный сброс кэша

    p3 = _make_post(b_tok, "третий")
    feed = _wait_feed(a_tok, lambda f: [p["id"] for p in f] == [p3, p2, p1])
    assert [p["id"] for p in feed] == [p3, p2, p1], \
        "холодная лента перестроена из БД целиком, а не частичным fan-out"


def scenario_lazy_rebuild():
    """Промах ключа ленты -> ленивая перестройка из БД == эталонный SQL."""
    from feed_cache import get_redis

    s = uuid.uuid4().hex[:8]
    a_id, a_tok = register(f"a_{s}")
    b_id, b_tok = register(f"b_{s}")
    assert client.put(f"/friend/add/{b_id}", headers=auth(a_tok)).status_code == 200
    ids = [_make_post(b_tok, f"пост {i}") for i in range(5)]
    _feed(a_tok)  # прогрев

    get_redis().flushdb()
    feed = _wait_feed(a_tok, lambda f: [p["id"] for p in f] == list(reversed(ids)))
    assert [p["id"] for p in feed] == list(reversed(ids))
    rows = db_rows(
        "SELECT p.id::text FROM posts p JOIN friends f ON f.friend_id = p.author_user_id "
        "WHERE f.user_id = %s ORDER BY p.seq DESC LIMIT 1000", (a_id,)
    )
    assert [p["id"] for p in feed] == [r['id'] for r in rows], "лента == эталонный SQL"
    r = get_redis()
    assert all(r.exists(f"post:{i}") for i in ids), "тела постов снова в кэше"


def scenario_rebuild_script():
    """Явная перестройка скриптом rebuild_feeds.py --user-id."""
    from feed_cache import get_redis

    s = uuid.uuid4().hex[:8]
    a_id, a_tok = register(f"a_{s}")
    b_id, b_tok = register(f"b_{s}")
    assert client.put(f"/friend/add/{b_id}", headers=auth(a_tok)).status_code == 200
    ids = [_make_post(b_tok, f"пост {i}") for i in range(5)]
    _feed(a_tok)

    get_redis().flushdb()
    subprocess.run([sys.executable, "scripts/rebuild_feeds.py", "--user-id", str(a_id)], check=True)
    r = get_redis()
    assert r.zcard(f"feed:{a_id}") == 5, "скрипт перестроил ленту"
    assert [p["id"] for p in _feed(a_tok)] == list(reversed(ids))


def scenario_feed_cap():
    """В ленте ровно 1000 самых свежих; offset за пределами -> пусто."""
    from feed_cache import get_redis
    from psycopg2.extras import execute_values

    s = uuid.uuid4().hex[:8]
    a_id, a_tok = register(f"a_{s}")
    b_id, b_tok = register(f"b_{s}")
    assert client.put(f"/friend/add/{b_id}", headers=auth(a_tok)).status_code == 200

    conn = get_db_connection()
    cur = conn.cursor()
    try:
        execute_values(
            cur, "INSERT INTO posts (id, author_user_id, text) VALUES %s",
            [(str(uuid.uuid4()), b_id, f"массовый пост {i}") for i in range(1050)]
        )
        conn.commit()
    finally:
        cur.close()
        put_db_connection(conn)

    subprocess.run([sys.executable, "scripts/rebuild_feeds.py", "--user-id", str(a_id)], check=True)
    assert get_redis().zcard(f"feed:{a_id}") == 1000, "обрезка до 1000"

    feed = _feed(a_tok, "?limit=1000")
    assert len(feed) == 1000
    newest = db_rows(
        "SELECT id::text FROM posts WHERE author_user_id = %s ORDER BY seq DESC LIMIT 1",
        (b_id,)
    )[0]['id']
    assert feed[0]["id"] == newest, "первый — самый свежий"
    assert _feed(a_tok, "?offset=1000") == [], "offset за пределами кэша -> пусто"


def scenario_uuid_forms():
    """Альтернативные записи UUID (uppercase, без дефисов) — тот же пост:
    инвалидация update/delete обязана работать по каноническому ключу."""
    s = uuid.uuid4().hex[:8]
    a_id, a_tok = register(f"a_{s}")
    b_id, b_tok = register(f"b_{s}")
    assert client.put(f"/friend/add/{b_id}", headers=auth(a_tok)).status_code == 200

    pid = _make_post(a_tok, "оригинал")
    _wait_feed(b_tok, lambda f: any(p["id"] == pid for p in f))  # прогрев ленты B

    upper = pid.upper()
    r = client.put("/post/update", json={"id": upper, "text": "через uppercase"}, headers=auth(a_tok))
    assert r.status_code == 200, f"update uppercase: {r.status_code} {r.text}"
    r = client.get(f"/post/get/{pid}", headers=auth(a_tok))
    assert r.json()["text"] == "через uppercase", "update uppercase не инвалидировал канонический кэш"
    texts = {p["id"]: p["text"] for p in _feed(b_tok)}
    assert texts[pid] == "через uppercase", "лента показывает устаревший текст после update uppercase"
    r = client.get(f"/post/get/{upper}", headers=auth(a_tok))
    assert r.status_code == 200 and r.json()["id"] == pid

    nodash = pid.replace("-", "")
    r = client.put(f"/post/delete/{nodash}", headers=auth(a_tok))
    assert r.status_code == 200, f"delete без дефисов: {r.status_code} {r.text}"
    r = client.get(f"/post/get/{pid}", headers=auth(a_tok))
    assert r.status_code == 404, "delete без дефисов не удалил канонический кэш"
    assert pid not in {p["id"] for p in _feed(b_tok)}, "удалённый пост остался в ленте"


def scenario_sql_cap():
    """SQL-fallback соблюдает границу 1000 так же, как кэш."""
    from feed_cache import sql_feed
    from psycopg2.extras import execute_values

    s = uuid.uuid4().hex[:8]
    a_id, a_tok = register(f"a_{s}")
    b_id, b_tok = register(f"b_{s}")
    assert client.put(f"/friend/add/{b_id}", headers=auth(a_tok)).status_code == 200
    conn = get_db_connection()
    cur = conn.cursor()
    try:
        execute_values(
            cur, "INSERT INTO posts (id, author_user_id, text) VALUES %s",
            [(str(uuid.uuid4()), b_id, f"пост {i}") for i in range(1050)]
        )
        conn.commit()
    finally:
        cur.close()
        put_db_connection(conn)

    conn = get_db_connection()
    try:
        assert sql_feed(conn, a_id, 1000, 10) == [], "offset=1000 в SQL-fallback -> пусто"
        assert len(sql_feed(conn, a_id, 990, 20)) == 10, "страница не пересекает границу 1000"
    finally:
        put_db_connection(conn)


def scenario_delete_full_feed():
    """Delete на полной ленте: 1001-й пост поднимается; fan-out держит 1000."""
    from feed_cache import get_redis
    from psycopg2.extras import execute_values

    s = uuid.uuid4().hex[:8]
    a_id, a_tok = register(f"a_{s}")
    b_id, b_tok = register(f"b_{s}")
    assert client.put(f"/friend/add/{b_id}", headers=auth(a_tok)).status_code == 200

    conn = get_db_connection()
    cur = conn.cursor()
    try:
        execute_values(
            cur, "INSERT INTO posts (id, author_user_id, text) VALUES %s",
            [(str(uuid.uuid4()), b_id, f"пост {i}") for i in range(1001)]
        )
        conn.commit()
    finally:
        cur.close()
        put_db_connection(conn)
    subprocess.run([sys.executable, "scripts/rebuild_feeds.py", "--user-id", str(a_id)], check=True)

    feed = _feed(a_tok, "?limit=1000")
    assert len(feed) == 1000
    rows = db_rows(
        "SELECT id::text FROM posts WHERE author_user_id = %s ORDER BY seq DESC LIMIT 1001",
        (b_id,)
    )
    newest, the_1001 = rows[0]['id'], rows[1000]['id']
    assert the_1001 not in {p["id"] for p in feed}

    r = client.put(f"/post/delete/{newest}", headers=auth(b_tok))
    assert r.status_code == 200
    feed2 = _feed(a_tok, "?limit=1000")
    assert len(feed2) == 1000, "после delete на полной ленте должен подняться 1001-й пост"
    assert the_1001 in {p["id"] for p in feed2}
    assert newest not in {p["id"] for p in feed2}

    # Fan-out на полной ленте: обрезка держит 1000, новый пост первый
    # (fan-out отложенный — ждём его поллингом).
    p_new = _make_post(b_tok, "свежий")
    _wait_feed(a_tok, lambda f: bool(f) and f[0]["id"] == p_new, query="?limit=1")
    assert get_redis().zcard(f"feed:{a_id}") == 1000, "fan-out обрезка на полной ленте"
    assert _feed(a_tok, "?limit=1")[0]["id"] == p_new


def scenario_unfriend_full_feed():
    """Unfriend на полной ленте: вытесненные посты оставшихся друзей поднимаются."""
    from psycopg2.extras import execute_values

    s = uuid.uuid4().hex[:8]
    a_id, a_tok = register(f"a_{s}")
    b_id, b_tok = register(f"b_{s}")
    c_id, c_tok = register(f"c_{s}")
    assert client.put(f"/friend/add/{b_id}", headers=auth(a_tok)).status_code == 200
    assert client.put(f"/friend/add/{c_id}", headers=auth(a_tok)).status_code == 200

    # C: 10 старых постов, B: 1000, C: 10 новых -> в ленте 10 новых C + 990 B,
    # 10 старых C вытеснены обрезкой.
    c_old = [_make_post(c_tok, f"C old {i}") for i in range(10)]
    conn = get_db_connection()
    cur = conn.cursor()
    try:
        execute_values(
            cur, "INSERT INTO posts (id, author_user_id, text) VALUES %s",
            [(str(uuid.uuid4()), b_id, f"B {i}") for i in range(1000)]
        )
        conn.commit()
    finally:
        cur.close()
        put_db_connection(conn)
    c_new = [_make_post(c_tok, f"C new {i}") for i in range(10)]
    subprocess.run([sys.executable, "scripts/rebuild_feeds.py", "--user-id", str(a_id)], check=True)

    feed = _wait_feed(a_tok, lambda f: len(f) == 1000, query="?limit=1000")
    assert len(feed) == 1000
    assert set(c_new) <= {p["id"] for p in feed}
    assert not (set(c_old) & {p["id"] for p in feed}), "старые посты C вытеснены"

    r = client.put(f"/friend/delete/{b_id}", headers=auth(a_tok))
    assert r.status_code == 200
    feed2 = _feed(a_tok, "?limit=1000")
    assert {p["id"] for p in feed2} == set(c_old) | set(c_new), \
        "после unfriend поднялись вытесненные посты C"


def scenario_stale_event_update():
    """Позднее событие create не перезаписывает свежий текст (update).

    Воркер перечитывает пост из БД при обработке: сообщение payload
    совещательный, источник правды — PostgreSQL."""
    from mq import publish_post_created

    s = uuid.uuid4().hex[:8]
    a_id, a_tok = register(f"a_{s}")
    b_id, b_tok = register(f"b_{s}")
    assert client.put(f"/friend/add/{b_id}", headers=auth(a_tok)).status_code == 200

    pid = _make_post(b_tok, "оригинал")
    _wait_feed(a_tok, lambda f: any(p["id"] == pid for p in f))

    r = client.put("/post/update", json={"id": pid, "text": "новый"}, headers=auth(b_tok))
    assert r.status_code == 200
    # Имитация «позднего» события create с устаревшим текстом.
    assert publish_post_created(pid, "оригинал", b_id) is True

    feed = _wait_feed(a_tok, lambda f: any(p["id"] == pid for p in f))
    texts = {p["id"]: p["text"] for p in feed}
    assert texts[pid] == "новый", "позднее событие перезаписало свежий текст"
    r = client.get(f"/post/get/{pid}", headers=auth(a_tok))
    assert r.json()["text"] == "новый", "тело поста в кэше устарело"


def scenario_stale_event_delete():
    """Позднее событие create не воскрешает удалённый пост."""
    from mq import publish_post_created

    s = uuid.uuid4().hex[:8]
    a_id, a_tok = register(f"a_{s}")
    b_id, b_tok = register(f"b_{s}")
    assert client.put(f"/friend/add/{b_id}", headers=auth(a_tok)).status_code == 200

    pid = _make_post(b_tok, "на удаление")
    _wait_feed(a_tok, lambda f: any(p["id"] == pid for p in f))

    r = client.put(f"/post/delete/{pid}", headers=auth(b_tok))
    assert r.status_code == 200
    # Имитация «позднего» события create уже удалённого поста.
    assert publish_post_created(pid, "на удаление", b_id) is True

    # Поллинг вместо фиксированного sleep (устойчиво к загруженному стенду):
    # ждём, пока воркер обработает позднее событие (перечитает БД и откажется).
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        r = client.get(f"/post/get/{pid}", headers=auth(a_tok))
        if r.status_code == 404:
            break
        time.sleep(0.3)
    assert not any(p["id"] == pid for p in _feed(a_tok)), \
        "удалённый пост воскрес в ленте после позднего события"
    r = client.get(f"/post/get/{pid}", headers=auth(a_tok))
    assert r.status_code == 404, "удалённый пост воскрес в кэше тел"


SCENARIOS = [
    ("scenario_friends", scenario_friends),
    ("scenario_posts_crud", scenario_posts_crud),
    ("scenario_old_token", scenario_old_token),
    ("scenario_feed_basic", scenario_feed_basic),
    ("scenario_feed_invalidation", scenario_feed_invalidation),
    ("scenario_cold_key", scenario_cold_key),
    ("scenario_lazy_rebuild", scenario_lazy_rebuild),
    ("scenario_rebuild_script", scenario_rebuild_script),
    ("scenario_feed_cap", scenario_feed_cap),
    ("scenario_uuid_forms", scenario_uuid_forms),
    ("scenario_sql_cap", scenario_sql_cap),
    ("scenario_delete_full_feed", scenario_delete_full_feed),
    ("scenario_unfriend_full_feed", scenario_unfriend_full_feed),
    ("scenario_stale_event_update", scenario_stale_event_update),
    ("scenario_stale_event_delete", scenario_stale_event_delete),
]


def main():
    failed = 0
    for name, fn in SCENARIOS:
        try:
            fn()
            print(f"PASS {name}", flush=True)
        except Exception:
            failed += 1
            print(f"FAIL {name}", flush=True)
            traceback.print_exc()
    print(f"итого: {len(SCENARIOS) - failed}/{len(SCENARIOS)} PASS", flush=True)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()