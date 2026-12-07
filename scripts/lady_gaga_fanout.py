# -*- coding: utf-8 -*-
"""Замер «эффекта Леди Гаги»: chunked fan-out селебрити через очередь.

    docker compose exec app python scripts/lady_gaga_fanout.py \
        --friends 3000 --worker-replicas 1 --out scripts/data/lady_gaga.json

Готовит селебрити с N друзьями (bulk в БД, общий bcrypt-хеш), прогревает их
ленты маркером в Redis (warm-ключи, иначе воркер корректно пропустит их),
публикует пост через API и замеряет время от публикации до появления поста
во ВСЕХ лентах. После замера тестовые данные удаляются (БД + Redis).

Прогнать дважды с разным числом воркеров (worker=1 и worker=4):
    docker compose up -d --scale worker=4 worker
Результаты — JSON для scripts/plot_online_feed.py и отчёта.
"""
import argparse
import json
import os
import sys
import time
import uuid

import httpx
from psycopg2.extras import execute_values

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from auth import get_password_hash
from database import get_db_connection, put_db_connection
from feed_cache import get_redis

BASE_URL = os.getenv("API_URL", "http://localhost:8000")
PASSWORD = "ladygaga-test"
SEED_MEMBER = "__seed__"


def create_users(cursor, suffix: str, n: int) -> tuple:
    """Селебрити + n друзей одним bulk-INSERT (общий хеш пароля).

    Возвращает (celeb_id, [friend_ids...]). RETURNING в execute_values
    с тысячами строк не отдаётся — берём id выборкой по суффиксу."""
    h = get_password_hash(PASSWORD)
    usernames = [f"lady_{suffix}_celeb"] + [f"lady_{suffix}_f{i}" for i in range(n)]
    execute_values(
        cursor,
        "INSERT INTO users (username, password_hash, first_name, last_name, birth_date, gender) VALUES %s",
        [(u, h, "Леди", "Гага", "1986-03-28", "female") for u in usernames],
    )
    cursor.execute("SELECT id, username FROM users WHERE username LIKE %s", (f"lady_{suffix}_%",))
    by_name = {r["username"]: r["id"] for r in cursor.fetchall()}
    assert len(by_name) == n + 1, f"создано {len(by_name)} из {n + 1} пользователей"
    return by_name[f"lady_{suffix}_celeb"], [by_name[f"lady_{suffix}_f{i}"] for i in range(n)]


def login(username: str) -> str:
    r = httpx.post(f"{BASE_URL}/login", data={"username": username, "password": PASSWORD}, timeout=30)
    assert r.status_code == 200, f"login: {r.status_code} {r.text}"
    return r.json()["access_token"]


def warm_feeds(friend_ids: list) -> None:
    """Маркер в каждую ленту: ключ становится «тёплым» и воркер его тронет."""
    r = get_redis()
    pipe = r.pipeline()
    for uid in friend_ids:
        pipe.zadd(f"feed:{uid}", {SEED_MEMBER: 0})
    pipe.execute()


def all_feeds_have(friend_ids: list, post_id: str) -> int:
    """Сколько лент уже содержат пост (score есть в ZSET)."""
    r = get_redis()
    pipe = r.pipeline()
    for uid in friend_ids:
        pipe.zscore(f"feed:{uid}", post_id)
    scores = pipe.execute()
    return sum(1 for s in scores if s is not None)


def cleanup(cursor, celeb_id: int, friend_ids: list, post_id: str) -> None:
    cursor.execute(
        "DELETE FROM friends WHERE user_id = ANY(%s) OR friend_id = ANY(%s)",
        ([celeb_id] + friend_ids, [celeb_id] + friend_ids),
    )
    cursor.execute("DELETE FROM posts WHERE author_user_id = %s", (celeb_id,))
    cursor.execute("DELETE FROM users WHERE id = ANY(%s)", ([celeb_id] + friend_ids,))
    r = get_redis()
    r.delete(*[f"feed:{uid}" for uid in friend_ids])
    r.delete(f"post:{post_id}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Замер chunked fan-out селебрити")
    parser.add_argument("--friends", type=int, default=3000)
    parser.add_argument("--worker-replicas", type=int, required=True,
                        help="сколько воркеров сейчас запущено (для отчёта)")
    parser.add_argument("--timeout", type=float, default=120.0)
    parser.add_argument("--out", default="scripts/data/lady_gaga.json")
    args = parser.parse_args()

    suffix = uuid.uuid4().hex[:6]
    conn = get_db_connection()
    cursor = conn.cursor()
    post_id = None
    try:
        celeb_id, friend_ids = create_users(cursor, suffix, args.friends)
        conn.commit()
        execute_values(
            cursor,
            "INSERT INTO friends (user_id, friend_id) VALUES %s",
            # Дружба симметричная (две строки), как в основном API: воркер
            # считает друзей по user_id=celeb, а fanout-обработчик перепроверяет
            # обратное направление (friend_id=celeb).
            [(celeb_id, f) for f in friend_ids] + [(f, celeb_id) for f in friend_ids],
        )
        conn.commit()
        warm_feeds(friend_ids)
        token = login(f"lady_{suffix}_celeb")

        print(f"селебрити {celeb_id}, друзей: {len(friend_ids)}, воркеров: {args.worker_replicas}")
        t0 = time.monotonic()
        r = httpx.post(f"{BASE_URL}/post/create",
                       json={"text": "пост селебрити"},
                       headers={"Authorization": f"Bearer {token}"}, timeout=30)
        assert r.status_code == 200, f"create: {r.status_code} {r.text}"
        post_id = r.json()
        create_ms = (time.monotonic() - t0) * 1000

        deadline = time.monotonic() + args.timeout
        done = 0
        while time.monotonic() < deadline:
            done = all_feeds_have(friend_ids, post_id)
            if done >= len(friend_ids):
                break
            time.sleep(0.2)
        elapsed = time.monotonic() - t0

        assert done == len(friend_ids), \
            f"пост появился в {done}/{len(friend_ids)} лент за {args.timeout} c"
        result = {
            "friends": len(friend_ids),
            "worker_replicas": args.worker_replicas,
            "create_ms": round(create_ms, 1),
            "elapsed_seconds": round(elapsed, 2),
            "posts_per_second": round(len(friend_ids) / elapsed, 1),
        }
        os.makedirs(os.path.dirname(args.out), exist_ok=True)
        with open(args.out, "w", encoding="utf-8") as f:
            json.dump(result, f, ensure_ascii=False, indent=2)
        print(f"PASS: {result}")

        cursor = conn.cursor()
        cleanup(cursor, celeb_id, friend_ids, post_id)
        conn.commit()
        print("тестовые данные удалены")
    finally:
        cursor.close()
        put_db_connection(conn)


if __name__ == "__main__":
    main()
