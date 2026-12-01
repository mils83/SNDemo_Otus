# -*- coding: utf-8 -*-
"""Сквозная верификация ДЗ «Лента постов от друзей».

Запуск внутри контейнера приложения:
    docker compose exec app python scripts/verify_feed.py

Сценарии выполняются по порядку, каждый создаёт своих пользователей
(уникальный uuid-суффикс, повторные прогоны не конфликтуют).
PASS/FAIL по каждому сценарию, exit 1 при любом FAIL.
"""
import os
import sys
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


SCENARIOS = [
    ("scenario_friends", scenario_friends),
    ("scenario_posts_crud", scenario_posts_crud),
    ("scenario_old_token", scenario_old_token),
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