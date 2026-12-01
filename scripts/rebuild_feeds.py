# -*- coding: utf-8 -*-
"""Перестройка кэшей лент из СУБД (ДЗ «Лента постов от друзей»).

    python scripts/rebuild_feeds.py             # все пользователи с друзьями
    python scripts/rebuild_feeds.py --user-id 42

Ленты перестраиваются батчами по 500 пользователей. Конфигурация БД/Redis
берётся из env, как в database.py и feed_cache.py. Запуск внутри контейнера:
    docker compose exec app python scripts/rebuild_feeds.py
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from database import get_db_connection, put_db_connection
from feed_cache import rebuild_feed

BATCH = 500


def main():
    parser = argparse.ArgumentParser(description="Перестройка кэшей лент из БД")
    parser.add_argument("--user-id", type=int, default=None,
                        help="перестроить ленту одного пользователя")
    args = parser.parse_args()

    conn = get_db_connection()
    total = 0
    try:
        if args.user_id is not None:
            rebuild_feed(conn, args.user_id)
            total = 1
        else:
            cursor = conn.cursor()
            try:
                cursor.execute("SELECT DISTINCT user_id FROM friends ORDER BY user_id")
                user_ids = [r['user_id'] for r in cursor.fetchall()]
            finally:
                cursor.close()
            for i in range(0, len(user_ids), BATCH):
                for uid in user_ids[i:i + BATCH]:
                    rebuild_feed(conn, uid)
                    total += 1
                print(f"перестроено {total}/{len(user_ids)} лент", flush=True)
    finally:
        put_db_connection(conn)
    print(f"итого перестроено лент: {total}")


if __name__ == "__main__":
    main()