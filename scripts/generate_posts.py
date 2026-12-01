# -*- coding: utf-8 -*-
"""Генерация тестовых данных ДЗ «Лента постов от друзей».

Дружбы и посты по существующим анкетам (scripts/generate_data.py).
Тексты постов — posts.txt из OtusTeam/highload: скачивается при первом
запуске в scripts/data/ (в репозиторий не коммитится).

    python scripts/generate_posts.py --users 1000 --friends 10 --posts 20000

--friends — среднее число друзей на пользователя (каждый инициирует
~friends/2 связей, дубли схлопываются). --posts 0 — все строки файла.
После наполнения ленты выбранных пользователей перестраиваются из БД.
"""
import argparse
import os
import random
import sys
import urllib.request
from uuid import uuid4

from psycopg2.extras import execute_values

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from database import get_db_connection, put_db_connection
from feed_cache import rebuild_feed

POSTS_URL = "https://raw.githubusercontent.com/OtusTeam/highload/master/homework/posts.txt"
DATA_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")
POSTS_FILE = os.path.join(DATA_DIR, "posts.txt")


def ensure_posts_file():
    if os.path.exists(POSTS_FILE):
        return
    os.makedirs(DATA_DIR, exist_ok=True)
    print(f"скачиваю {POSTS_URL} ...", flush=True)
    urllib.request.urlretrieve(POSTS_URL, POSTS_FILE)


def main():
    parser = argparse.ArgumentParser(description="Тестовые дружбы и посты")
    parser.add_argument("--users", type=int, default=1000,
                        help="сколько первых анкет задействовать")
    parser.add_argument("--friends", type=int, default=10,
                        help="среднее число друзей на пользователя")
    parser.add_argument("--posts", type=int, default=0,
                        help="число постов (0 — все строки posts.txt)")
    args = parser.parse_args()

    ensure_posts_file()
    with open(POSTS_FILE, encoding="utf-8") as f:
        lines = [ln.strip() for ln in f if ln.strip()]
    if args.posts > 0 and args.posts < len(lines):
        lines = random.sample(lines, args.posts)
    print(f"строк постов: {len(lines)}", flush=True)

    conn = get_db_connection()
    try:
        cursor = conn.cursor()
        cursor.execute("SELECT id FROM users ORDER BY id LIMIT %s", (args.users,))
        user_ids = [r['id'] for r in cursor.fetchall()]
        if len(user_ids) < 2:
            sys.exit("мало анкет — сначала выполните scripts/generate_data.py")

        # Дружбы: случайные симметричные связи, канонические пары без дублей.
        pairs = set()
        picks = max(1, args.friends // 2)
        for uid in user_ids:
            for fid in random.sample(user_ids, min(picks + 1, len(user_ids))):
                if fid != uid:
                    pairs.add((min(uid, fid), max(uid, fid)))
        execute_values(
            cursor,
            "INSERT INTO friends (user_id, friend_id) VALUES %s ON CONFLICT DO NOTHING",
            [(a, b) for a, b in pairs] + [(b, a) for a, b in pairs],
            page_size=1000,
        )

        # Посты: автор — случайный из выбранных анкет.
        execute_values(
            cursor,
            "INSERT INTO posts (id, author_user_id, text) VALUES %s",
            [(str(uuid4()), random.choice(user_ids), text) for text in lines],
            page_size=1000,
        )
        conn.commit()
        cursor.close()
        print(f"дружбы: {len(pairs)} связей ({len(pairs) * 2} строк), "
              f"посты: {len(lines)}", flush=True)

        # Перестройка кэшей лент из БД.
        for i, uid in enumerate(user_ids, 1):
            rebuild_feed(conn, uid)
            if i % 200 == 0:
                print(f"перестроено {i}/{len(user_ids)} лент", flush=True)
        print(f"итого перестроено лент: {len(user_ids)}", flush=True)
    finally:
        put_db_connection(conn)


if __name__ == "__main__":
    main()