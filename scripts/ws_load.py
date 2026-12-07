# -*- coding: utf-8 -*-
"""Замер линейной масштабируемости WebSocket-сервиса.

    docker compose exec app python scripts/ws_load.py \
        --targets social-ws-1:8000 --clients 300 --posts 3 \
        --out scripts/data/ws_1.json
    docker compose up -d --scale ws=3 ws
    docker compose exec app python scripts/ws_load.py \
        --targets social-ws-1:8000,social-ws-2:8000,social-ws-3:8000 \
        --clients 300 --posts 3 --out scripts/data/ws_3.json

Готовит publisher и N клиентов (bulk в БД, JWT генерируется локально),
делает их друзьями, подключает клиентов к ЯВНО заданным инстансам ws
(внутри compose-сети имена social-ws-1..N), publisher публикует посты,
каждый клиент считает доставленные события и их задержку. Вклад по
инстансам проверяется по заголовку X-WS-Instance. После замера данные
удаляются (БД + Redis).
"""
import argparse
import asyncio
import json
import os
import sys
import time
import uuid

import httpx
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from auth import create_access_token, get_password_hash
from database import get_db_connection, put_db_connection
from feed_cache import get_redis
from psycopg2.extras import execute_values

BASE_URL = os.getenv("API_URL", "http://localhost:8000")
PASSWORD = "wsload-test"
CONNECT_CONCURRENCY = 50
EVENT_TIMEOUT = 60.0


def prepare_users(n_clients: int) -> tuple:
    """Publisher + n клиентов, дружба в обе стороны. Возвращает ids и имена."""
    suffix = uuid.uuid4().hex[:6]
    h = get_password_hash(PASSWORD)
    conn = get_db_connection()
    cursor = conn.cursor()
    try:
        usernames = [f"wsload_{suffix}_pub"] + [f"wsload_{suffix}_c{i}" for i in range(n_clients)]
        execute_values(
            cursor,
            "INSERT INTO users (username, password_hash, first_name, last_name, birth_date, gender) VALUES %s",
            [(u, h, "WS", "Load", "1990-01-01", "male") for u in usernames],
        )
        cursor.execute("SELECT id, username FROM users WHERE username LIKE %s", (f"wsload_{suffix}_%",))
        by_name = {r["username"]: r["id"] for r in cursor.fetchall()}
        pub = by_name[f"wsload_{suffix}_pub"]
        clients = [by_name[f"wsload_{suffix}_c{i}"] for i in range(n_clients)]
        execute_values(
            cursor,
            "INSERT INTO friends (user_id, friend_id) VALUES %s",
            [(pub, c) for c in clients] + [(c, pub) for c in clients],
        )
        conn.commit()
        return pub, clients
    finally:
        cursor.close()
        put_db_connection(conn)


def cleanup(pub: int, clients: list, post_ids: list) -> None:
    conn = get_db_connection()
    cursor = conn.cursor()
    try:
        cursor.execute("DELETE FROM friends WHERE user_id = ANY(%s) OR friend_id = ANY(%s)",
                       ([pub] + clients, [pub] + clients))
        cursor.execute("DELETE FROM posts WHERE id = ANY(%s::uuid[])", (post_ids,))
        cursor.execute("DELETE FROM users WHERE id = ANY(%s)", ([pub] + clients,))
        conn.commit()
    finally:
        cursor.close()
        put_db_connection(conn)
    r = get_redis()
    keys = [f"feed:{u}" for u in clients + [pub]] + [f"post:{p}" for p in post_ids]
    for i in range(0, len(keys), 500):
        r.delete(*keys[i:i + 500])


async def connect_all(tokens_urls: list) -> list:
    """Подключить всех клиентов; [(ws, instance, url)] в порядке подключения."""
    sem = asyncio.Semaphore(CONNECT_CONCURRENCY)
    results = [None] * len(tokens_urls)

    async def one(i: int, token: str, url: str):
        async with sem:
            ws = await connect(url, additional_headers={"Authorization": f"Bearer {token}"},
                               open_timeout=20)
            instance = ws.response.headers.get("x-ws-instance", "?") if getattr(ws, "response", None) else "?"
            results[i] = (ws, instance, url)

    await asyncio.gather(*(one(i, t, u) for i, (t, u) in enumerate(tokens_urls)))
    return results


async def read_events(ws, posts_count: int, create_times: dict, deadline: float) -> dict:
    """Читать события, пока не собраны все ожидаемые посты или deadline."""
    latencies, got = [], set()
    try:
        while time.monotonic() < deadline:
            left = deadline - time.monotonic()
            raw = await asyncio.wait_for(ws.recv(), timeout=min(max(left, 0.1), 5.0))
            try:
                payload = json.loads(raw)
            except ValueError:
                continue
            pid = payload.get("postId")
            if pid in create_times and pid not in got:
                got.add(pid)
                latencies.append((time.monotonic() - create_times[pid]) * 1000)
            if posts_count and len(got) >= posts_count:
                break
    except (asyncio.TimeoutError, TimeoutError, ConnectionClosed):
        pass
    return {"delivered": len(got), "latencies": latencies}


async def main_async(args) -> dict:
    targets = [t.strip() for t in args.targets.split(",") if t.strip()]
    urls = [f"ws://{t}/post/feed/posted" for t in targets]
    pub_id, client_ids = prepare_users(args.clients)
    post_ids = []
    try:
        tokens = [create_access_token({"sub": f"u{u}", "uid": u}) for u in client_ids]
        tokens_urls = [(tok, urls[i % len(urls)]) for i, tok in enumerate(tokens)]

        print(f"клиентов: {len(client_ids)}, инстансов: {len(urls)}")
        t0 = time.monotonic()
        conns = await connect_all(tokens_urls)
        connect_seconds = time.monotonic() - t0
        print(f"подключено за {connect_seconds:.2f} c")

        per_instance = {}
        for _, inst, _ in conns:
            stat = per_instance.setdefault(inst, {"connections": 0, "delivered": 0})
            stat["connections"] += 1

        readers, create_times = [], {}
        async def publish(n: int):
            async with httpx.AsyncClient(base_url=BASE_URL, timeout=30) as ac:
                for _ in range(n):
                    r = await ac.post("/post/create", json={"text": "ws load"},
                                      headers={"Authorization": f"Bearer {pub_token}"})
                    assert r.status_code == 200, f"create: {r.status_code} {r.text}"
                    pid = r.json()
                    create_times[pid] = time.monotonic()
                    post_ids.append(pid)

        pub_token = create_access_token({"sub": f"u{pub_id}", "uid": pub_id})
        total_expected = len(client_ids) * args.posts
        deadline = time.monotonic() + EVENT_TIMEOUT
        for ws, _, _ in conns:
            readers.append(asyncio.create_task(read_events(ws, args.posts, create_times, deadline)))

        await publish(args.posts)
        results = await asyncio.gather(*readers)
        delivered = sum(r["delivered"] for r in results)
        latencies = sorted(l for r in results for l in r["latencies"])
        p95 = latencies[int(len(latencies) * 0.95)] if latencies else None

        for (ws, inst, _), r in zip(conns, results):
            per_instance[inst]["delivered"] += r["delivered"]
        for ws, _, _ in conns:
            try:
                await ws.close()
            except Exception:
                pass

        result = {
            "replicas": len(urls),
            "clients": len(client_ids),
            "posts": args.posts,
            "total_expected": total_expected,
            "delivered": delivered,
            "connect_seconds": round(connect_seconds, 2),
            "delivery_p95_ms": round(p95, 1) if p95 is not None else None,
            "per_instance": per_instance,
        }
        os.makedirs(os.path.dirname(args.out), exist_ok=True)
        with open(args.out, "w", encoding="utf-8") as f:
            json.dump(result, f, ensure_ascii=False, indent=2)
        print(f"{'PASS' if delivered >= total_expected else 'FAIL'}: {result}")
        return result
    finally:
        cleanup(pub_id, client_ids, post_ids)


def main() -> None:
    parser = argparse.ArgumentParser(description="Замер масштабируемости WS")
    parser.add_argument("--targets", required=True,
                        help="имена инстансов через запятую, например social-ws-1:8000,social-ws-2:8000")
    parser.add_argument("--clients", type=int, default=300)
    parser.add_argument("--posts", type=int, default=3)
    parser.add_argument("--out", default="scripts/data/ws_scaling.json")
    args = parser.parse_args()
    res = asyncio.run(main_async(args))
    expected = res["total_expected"]
    if res["delivered"] < expected:
        sys.exit(1)


if __name__ == "__main__":
    main()
