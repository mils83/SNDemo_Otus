# -*- coding: utf-8 -*-
"""
Клиент нагрузки на запись (ДЗ №9 «Репликация»).

Шлёт POST /perf/write (без auth) параллельными воркерами и сохраняет CSV
с фактом каждой попытки фазы замера: ts_iso,id,status (id пустой при
не-201; status = HTTP-код или тип исключения). По CSV скрипт
scripts/verify_loss.py после failover проверяет, какие записи,
подтверждённые кворумом, реально выжили на мастере.

Пример запуска:
    python scripts/write_load.py --concurrency 20 --duration 60 \
        --out docs/reports/replication/write_fo.csv
"""
import argparse
import asyncio
import csv
import itertools
import os
import time
from datetime import datetime, timezone

import httpx

BASE_URL = os.getenv("BASE_URL", "http://localhost:8000")


async def worker(client: httpx.AsyncClient, stop_at: float, rows: list,
                 seq: itertools.count):
    """Воркер: один POST /perf/write за итерацию, строка на каждую попытку."""
    i = 0
    while time.perf_counter() < stop_at:
        i += 1
        ts_iso = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
        try:
            r = await client.post(
                f"{BASE_URL}/perf/write",
                json={"payload": f"load-{int(time.time())}-{next(seq)}"})
            if r.status_code == 201:
                rows.append((ts_iso, r.json()["id"], 201))
            else:
                rows.append((ts_iso, None, r.status_code))
        except Exception as e:
            rows.append((ts_iso, None, type(e).__name__))


async def run(concurrency: int, duration: float, warmup: float):
    rows = []
    limits = httpx.Limits(max_connections=concurrency + 10,
                          max_keepalive_connections=concurrency + 10)
    async with httpx.AsyncClient(timeout=httpx.Timeout(30.0), limits=limits) as client:
        seq = itertools.count()
        # warmup: прогрев соединений/пула, его строки в CSV не попадают
        await asyncio.gather(*[worker(client, time.perf_counter() + warmup,
                                      rows, seq)
                               for _ in range(concurrency)])
        rows.clear()  # warmup не учитываем
        start = time.perf_counter()
        stop_at = start + duration
        await asyncio.gather(*[worker(client, stop_at, rows, seq)
                               for _ in range(concurrency)])
        elapsed = time.perf_counter() - start
    return elapsed, rows


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--concurrency", type=int, default=20)
    ap.add_argument("--duration", type=float, default=60.0)
    ap.add_argument("--warmup", type=float, default=3.0,
                    help="прогрев (с), его строки в CSV не пишутся")
    ap.add_argument("--out", default=os.path.join(
        os.path.dirname(__file__), "..", "docs", "reports", "replication",
        "write_fo.csv"))
    args = ap.parse_args()

    elapsed, rows = await run(args.concurrency, args.duration, args.warmup)

    confirmed = sum(1 for _, _, status in rows if status == 201)
    failed = len(rows) - confirmed
    print(f"confirmed = {confirmed}")
    print(f"failed = {failed}")
    if elapsed > 0:
        print(f"длительность = {elapsed:.1f} с "
              f"({len(rows) / elapsed:.1f} rps)")

    os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
    with open(args.out, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["ts_iso", "id", "status"])
        # только фактические попытки фазы замера, включая неудачи
        w.writerows(rows)
    print(f"Сохранено в {os.path.abspath(args.out)}")


if __name__ == "__main__":
    asyncio.run(main())
