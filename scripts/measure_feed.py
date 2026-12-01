# -*- coding: utf-8 -*-
"""Лёгкий замер «лента из кэша vs SQL» (ДЗ «Лента постов от друзей»).

Регистрирует своего пользователя через API, добавляет в друзья случайных
сгенерированных авторов с постами (лента прогревается backfill'ом).
Основное сравнение — честное, in-process: feed_cache.get_feed (кэш) против
feed_cache.sql_feed (SQL), один и тот же путь без HTTP. Дополнительно
печатается полный HTTP-путь GET /post/feed для контекста (HTTP+JWT дороже
обоих путей данных и не годится для сравнения кэша с SQL).

    docker compose exec app python scripts/measure_feed.py --requests 200
"""
import argparse
import os
import random
import sys
import time
import uuid

import httpx

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from database import get_db_connection, put_db_connection
from feed_cache import get_feed, sql_feed

BASE_URL = os.getenv("BASE_URL", "http://localhost:8000")
PASSWORD = "testpass123"


def percentile(values: list, p: float) -> float:
    s = sorted(values)
    return s[min(len(s) - 1, int(len(s) * p))]


def stats_line(name: str, ms: list) -> str:
    return (f"{name}: avg={sum(ms) / len(ms):.2f} "
            f"p50={percentile(ms, 0.50):.2f} p95={percentile(ms, 0.95):.2f} мс "
            f"(n={len(ms)})")


def main():
    parser = argparse.ArgumentParser(description="Замер ленты: кэш vs SQL")
    parser.add_argument("--requests", type=int, default=200)
    parser.add_argument("--friends", type=int, default=20)
    args = parser.parse_args()

    client = httpx.Client(base_url=BASE_URL, timeout=30)
    username = f"measure_{uuid.uuid4().hex[:8]}"
    r = client.post("/user/register", json={
        "username": username, "password": PASSWORD,
        "first_name": "Замер", "last_name": "Замеров",
        "birth_date": "1990-01-01", "gender": "male",
    })
    assert r.status_code == 201, r.text
    user_id = r.json()["id"]
    token = client.post("/login", data={"username": username, "password": PASSWORD}).json()["access_token"]
    headers = {"Authorization": f"Bearer {token}"}

    # Друзья — случайные авторы, у которых есть посты.
    conn = get_db_connection()
    cursor = conn.cursor()
    try:
        cursor.execute("SELECT DISTINCT author_user_id FROM posts ORDER BY author_user_id LIMIT 1000")
        authors = [r['author_user_id'] for r in cursor.fetchall()]
    finally:
        cursor.close()
        put_db_connection(conn)
    chosen = random.sample(authors, min(args.friends, len(authors)))
    for uid in chosen:
        r = client.put(f"/friend/add/{uid}", headers=headers)
        assert r.status_code == 200, r.text

    # Прогрев (лента уже тёплая после backfill, первые запросы вне замера).
    for _ in range(10):
        assert client.get("/post/feed?limit=10", headers=headers).status_code == 200

    # HTTP-путь (контекст): полный цикл запроса с авторизацией.
    http_ms = []
    for _ in range(args.requests):
        t0 = time.perf_counter()
        r = client.get("/post/feed?limit=10", headers=headers)
        http_ms.append((time.perf_counter() - t0) * 1000)
        assert r.status_code == 200, r.text

    # Честное сравнение путей данных in-process, без HTTP.
    cache_ms = []
    sql_ms = []
    conn = get_db_connection()
    try:
        for _ in range(20):  # прогрев
            get_feed(conn, user_id, 0, 10)
            sql_feed(conn, user_id, 0, 10)
        for _ in range(args.requests):
            t0 = time.perf_counter()
            get_feed(conn, user_id, 0, 10)
            cache_ms.append((time.perf_counter() - t0) * 1000)
        for _ in range(args.requests):
            t0 = time.perf_counter()
            sql_feed(conn, user_id, 0, 10)
            sql_ms.append((time.perf_counter() - t0) * 1000)
    finally:
        put_db_connection(conn)

    print(stats_line("HTTP GET /post/feed (контекст)", http_ms))
    print(stats_line("кэш get_feed (in-process)     ", cache_ms))
    print(stats_line("SQL sql_feed (in-process)     ", sql_ms))
    speedup = (sum(sql_ms) / len(sql_ms)) / (sum(cache_ms) / len(cache_ms))
    print(f"ускорение кэша над SQL по avg: {speedup:.1f}x")


if __name__ == "__main__":
    main()