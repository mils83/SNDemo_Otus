# -*- coding: utf-8 -*-
"""Read-замер диалогов на фиксированном размере истории.

    docker compose exec app python scripts/dialog_read_bench.py \
        --messages 1000 --seconds 30 --threads 4 --out scripts/data/read_tt.json

Создаёт пару пользователей, шлёт N сообщений через API (тем самым бэкендом,
который сейчас настроен в app), затем N секунд читает `list` в несколько
потоков. Результат — JSON с RPS и перцентилями; метка backend берётся из
`DIALOGS_BACKEND`.
"""
import argparse
import json
import os
import threading
import time
import uuid

import httpx

BASE_URL = os.getenv("API_URL", "http://localhost:8000")
PASSWORD = "testpass123"


def percentile(values: list, q: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, int(round(q * (len(ordered) - 1))))
    return ordered[idx]


def register(client: httpx.Client) -> tuple:
    username = f"readbench_{uuid.uuid4().hex[:8]}"
    r = client.post("/user/register", json={
        "username": username, "password": PASSWORD,
        "first_name": "Read", "last_name": "Bench",
        "birth_date": "1990-01-01", "gender": "male",
    })
    r.raise_for_status()
    uid = r.json()["id"]
    r = client.post("/login", data={"username": username, "password": PASSWORD})
    r.raise_for_status()
    return uid, r.json()["access_token"]


def seed(client: httpx.Client, sender: dict, recipient_id: int, count: int) -> None:
    headers = {"Authorization": f"Bearer {sender['token']}"}
    for i in range(count):
        r = client.post(f"/dialog/{recipient_id}/send",
                        json={"text": f"seed-{i}"}, headers=headers)
        r.raise_for_status()


def main() -> None:
    parser = argparse.ArgumentParser(description="Read-замер диалогов")
    parser.add_argument("--messages", type=int, default=1000)
    parser.add_argument("--seconds", type=int, default=30)
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--out", default="scripts/data/read.json")
    args = parser.parse_args()

    with httpx.Client(base_url=BASE_URL, timeout=30) as client:
        a_id, a_token = register(client)
        b_id, _ = register(client)
        sender = {"id": a_id, "token": a_token}
        print(f"сеем {args.messages} сообщений...")
        seed(client, sender, b_id, args.messages)
        r = client.get(f"/dialog/{b_id}/list",
                       headers={"Authorization": f"Bearer {a_token}"})
        assert r.status_code == 200 and len(r.json()) == args.messages

    stop = threading.Event()
    lock = threading.Lock()
    latencies, errors = [], [0]

    def worker():
        with httpx.Client(base_url=BASE_URL, timeout=30) as client:
            headers = {"Authorization": f"Bearer {a_token}"}
            while not stop.is_set():
                t0 = time.perf_counter()
                try:
                    r = client.get(f"/dialog/{b_id}/list", headers=headers)
                    ok = r.status_code == 200 and len(r.json()) == args.messages
                except httpx.HTTPError:
                    ok = False
                with lock:
                    latencies.append((time.perf_counter() - t0) * 1000)
                    if not ok:
                        errors[0] += 1

    threads = [threading.Thread(target=worker, daemon=True) for _ in range(args.threads)]
    start = time.monotonic()
    for t in threads:
        t.start()
    time.sleep(args.seconds)
    stop.set()
    elapsed = time.monotonic() - start
    for t in threads:
        t.join(timeout=10)

    result = {
        "backend": os.getenv("DIALOGS_BACKEND", "tarantool"),
        "messages": args.messages,
        "seconds": round(elapsed, 2),
        "threads": args.threads,
        "requests": len(latencies),
        "rps": round(len(latencies) / elapsed, 1),
        "p50_ms": round(percentile(latencies, 0.50), 2),
        "p95_ms": round(percentile(latencies, 0.95), 2),
        "errors": errors[0],
    }
    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(result, f, ensure_ascii=False, indent=2)
    print(json.dumps(result, ensure_ascii=False))
    raise SystemExit(0 if errors[0] == 0 else 1)


if __name__ == "__main__":
    main()
