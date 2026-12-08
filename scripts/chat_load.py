# -*- coding: utf-8 -*-
"""Генератор нагрузки на v1 чат-сервиса с per-second CSV-метриками.

Регистрирует K пар пользователей через монолит (BASE_URL) и потоками шлёт/читает
их диалоги уже в чат-сервис по REST v1. CSV-колонки те же, что у dialog_load.py:
ts,rps_send,rps_list,p50_ms,p95_ms,errors_send,errors_list.
run_load() импортируется и запускается в потоке, как в dialog_load.py.

Запуск: python scripts/chat_load.py --seconds 10 --pairs 4 \
        --base-url http://chat:8000 --out scripts/data/chat_load.csv
Exit code 0 только если ошибок 0.
"""
import argparse
import csv
import os
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import httpx

# Регистрация/логин — через монолит, нагрузка — на v1 чат-сервиса.
BASE_URL = os.getenv("BASE_URL", "http://localhost:8000")
CHAT_URL = os.getenv("CHAT_URL", "http://chat:8000")
PASSWORD = "testpass123"


def _percentile(values: list, q: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    idx = min(len(s) - 1, int(round(q * (len(s) - 1))))
    return s[idx]


def run_load(seconds: int, pairs: int, out: str, base_url: str = CHAT_URL) -> dict:
    """Гонять нагрузку seconds секунд; писать per-second CSV; вернуть сводку."""
    if seconds < 1 or pairs < 1:
        raise ValueError("seconds и pairs должны быть >= 1")
    stop = threading.Event()
    lock = threading.Lock()
    buckets = {}  # second_index -> list[(kind, latency_ms, ok)]

    def record(kind: str, ms: float, ok: bool):
        idx = int(time.time() - start)
        with lock:
            buckets.setdefault(idx, []).append((kind, ms, ok))

    # Монолит выписывает JWT; чат-сервис проверяет его общим секретом.
    with httpx.Client(base_url=BASE_URL, timeout=30) as reg:
        users = []
        for i in range(pairs):
            pair = []
            for _ in range(2):
                username = f"chatload_{uuid4().hex}"
                r = reg.post("/user/register", json={
                    "username": username, "password": PASSWORD,
                    "first_name": "Нагрузка", "last_name": "Тестова",
                    "birth_date": "1990-01-01", "gender": "female",
                })
                r.raise_for_status()
                uid = r.json()["id"]
                r = reg.post("/login", data={"username": username, "password": PASSWORD})
                r.raise_for_status()
                pair.append({"id": uid, "token": r.json()["access_token"]})
            users.append(pair)

    start = time.time()

    def worker(pair):
        a, b = pair
        headers = {"Authorization": f"Bearer {a['token']}"}
        n = 0
        with httpx.Client(base_url=base_url, timeout=30) as client:
            while not stop.is_set():
                n += 1
                t0 = time.perf_counter()
                try:
                    r = client.post(f"/v1/dialogs/{b['id']}/messages",
                                    json={"text": f"load-{n}"}, headers=headers)
                    ok = r.status_code == 201
                except httpx.HTTPError:
                    ok = False
                record("send", (time.perf_counter() - t0) * 1000, ok)
                t0 = time.perf_counter()
                try:
                    r = client.get(f"/v1/dialogs/{b['id']}/messages",
                                   params={"limit": 50}, headers=headers)
                    ok = r.status_code == 200
                except httpx.HTTPError:
                    ok = False
                record("list", (time.perf_counter() - t0) * 1000, ok)

    threads = [threading.Thread(target=worker, args=(p,), daemon=True) for p in users]
    for t in threads:
        t.start()

    out_path = Path(out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    totals = {"send": 0, "list": 0, "errors_send": 0, "errors_list": 0}
    with out_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["ts", "rps_send", "rps_list", "p50_ms", "p95_ms",
                         "errors_send", "errors_list"])

        def flush(sec: int, events: list):
            """Записать строку за секунду и учесть её в итогах."""
            sends = [e for e in events if e[0] == "send"]
            lists = [e for e in events if e[0] == "list"]
            lat = [e[1] for e in events]
            es = sum(1 for e in sends if not e[2])
            el = sum(1 for e in lists if not e[2])
            totals["send"] += len(sends)
            totals["list"] += len(lists)
            totals["errors_send"] += es
            totals["errors_list"] += el
            ts = datetime.fromtimestamp(start + sec, tz=timezone.utc).isoformat()
            writer.writerow([ts, len(sends), len(lists),
                             round(_percentile(lat, 0.50), 2),
                             round(_percentile(lat, 0.95), 2), es, el])
            f.flush()

        last_events = []
        for sec in range(seconds):
            # Абсолютный дедлайн секунды: запись CSV не должна сдвигать
            # границы окон, иначе за 120 итераций накапливается дрейф и
            # последняя строка забирает лишние события.
            delay = start + sec + 1 - time.time()
            if delay > 0:
                time.sleep(delay)
            with lock:
                events = buckets.pop(sec, [])
            if sec < seconds - 1:
                flush(sec, events)
            else:
                # Последнюю секунду придержим: к ней же добавим остаток,
                # записанный до остановки потоков, чтобы не появлялась
                # отдельная «неполная» строка с ложным падением RPS.
                last_events = events
        # Останавливаем потоки и добираем остаток: неполная последняя секунда
        # (и всё, что успело записаться до остановки) не должна теряться —
        # иначе total_send/errors расходятся с фактическими запросами.
        stop.set()
        for t in threads:
            t.join(timeout=35)
        with lock:
            for key in sorted(buckets):
                last_events.extend(buckets.pop(key))
        flush(seconds - 1, last_events)

    summary = {
        "seconds": seconds,
        "pairs": pairs,
        "total_send": totals["send"],
        "total_list": totals["list"],
        "errors_send": totals["errors_send"],
        "errors_list": totals["errors_list"],
        "started_at": datetime.fromtimestamp(start, tz=timezone.utc).isoformat(),
        "csv": str(out_path),
    }
    print(f"load summary: {summary}")
    return summary


def main():
    parser = argparse.ArgumentParser(description="Нагрузка на v1 чат-сервиса с CSV-метриками")
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--pairs", type=int, default=4)
    parser.add_argument("--out", default="scripts/data/chat_load.csv")
    parser.add_argument("--base-url", default=CHAT_URL,
                        help="адрес v1 чат-сервиса (по умолчанию CHAT_URL)")
    args = parser.parse_args()
    summary = run_load(args.seconds, args.pairs, args.out, args.base_url)
    raise SystemExit(0 if summary["errors_send"] + summary["errors_list"] == 0 else 1)


if __name__ == "__main__":
    main()
