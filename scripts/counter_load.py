# -*- coding: utf-8 -*-
"""Нагрузочный генератор read-heavy профиля для сервиса счётчиков.

Перед стартом создаёт 200 ключей namespace `load` (чанки по 100 операций —
лимит batch-API). Затем потоки гоняют 90% batch-чтений по 10 ключей и 10%
apply с delta=+1 и уникальным idempotency_key через Nginx (:8081).

CSV (одна строка в секунду):
    ts,rps,read_rps,write_rps,p50_ms,p95_ms,errors,cache_hits_delta,cache_misses_delta

Запуск в контейнере app:
    docker compose exec -T app python scripts/counter_load.py \
        --base-url http://nginx:8081 --seconds 90 --threads 16 \
        --out scripts/data/counter_load.csv

Рядом с CSV пишется `<out>.summary.json` (сводка, cache hit ratio, X-Upstream).
Exit code 0 только если errors=0.
"""
import argparse
import csv
import json
import os
import random
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import httpx

SERVICE_TOKEN = os.getenv("COUNTER_API_TOKEN", "counter-internal-token")
NAMESPACE = "load"
SEED_KEYS = 200
SEED_CHUNK = 100
BATCH_READ = 10
HEADERS = {"X-Service-Token": SERVICE_TOKEN}
CSV_HEADER = [
    "ts", "rps", "read_rps", "write_rps", "p50_ms", "p95_ms",
    "errors", "cache_hits_delta", "cache_misses_delta",
]


def _percentile(values: list, q: float) -> float:
    """Перцентиль по отсортированной выборке (как в остальных load-скриптах)."""
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, int(round(q * (len(ordered) - 1))))
    return ordered[index]


def _request(client: httpx.Client, method: str, path: str, *,
             params: dict | None = None, body: dict | None = None,
             retries: int = 3, validator=None):
    """Запрос с повторами; вернуть (response, payload, attempts, error).

    response — последний HTTP-ответ (None при сетевой ошибке), payload — тело
    только при успехе и валидной форме. Повтор write безопасен: idempotency_key
    не меняется между попытками. Между попытками — короткий backoff: при
    деградации counter (например, Redis лёг и чтения ушли в БД) мгновенный
    hot-loop повторов только добивает пул соединений.
    """
    last_response = None
    last_error = ""
    for attempt in range(1, retries + 2):
        try:
            response = client.request(
                method, path, params=params, json=body)
        except httpx.HTTPError as exc:
            last_error = f"{type(exc).__name__}: {exc}"
        else:
            last_response = response
            if response.status_code != 200:
                last_error = (
                    f"HTTP {response.status_code}: {response.text[:200]}")
            else:
                try:
                    payload = response.json()
                except ValueError:
                    last_error = "ответ не JSON"
                else:
                    if validator is None:
                        return response, payload, attempt, last_error
                    try:
                        valid = bool(validator(payload))
                    except Exception as exc:  # noqa: BLE001 — кривая форма
                        valid = False
                        last_error = f"неожиданный ответ: {exc}"
                    if valid:
                        return response, payload, attempt, last_error
                    last_error = last_error or "неожиданная форма ответа"
        if attempt <= retries:
            # Экспоненциальный backoff с джиттером: при исчерпании пула
            # соединений counter мгновенные повторы всех потоков только
            # повторяют 503; пауза даёт пулу освободиться.
            delay = min(0.2 * (2 ** (attempt - 1)), 1.0)
            time.sleep(delay * random.uniform(0.8, 1.2))
    return last_response, None, retries + 1, last_error


def _parse_cache_metrics(text: str) -> dict | None:
    """Вытащить cache hits/misses/failures из Prometheus-текста /metrics."""
    names = {
        "counter_cache_hits": "hits",
        "counter_cache_hits_total": "hits",
        "counter_cache_misses": "misses",
        "counter_cache_misses_total": "misses",
        "counter_cache_failures": "failures",
        "counter_cache_failures_total": "failures",
    }
    result = {"hits": None, "misses": None, "failures": None}
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        if len(parts) < 2 or parts[0] not in names:
            continue
        try:
            result[names[parts[0]]] = float(parts[1])
        except ValueError:
            continue
    if any(value is None for value in result.values()):
        return None
    return result


def _scrape_metrics(client: httpx.Client) -> dict | None:
    """Прочитать /metrics (cache-метрики); при ошибке — None."""
    try:
        response = client.get("/metrics", timeout=5)
    except httpx.HTTPError:
        return None
    if response.status_code != 200:
        return None
    return _parse_cache_metrics(response.text)


def _seed_keys(client: httpx.Client, retries: int) -> list[str]:
    """Создать 200 ключей namespace `load` чанками по 100 операций."""
    keys = [f"key-{index:03d}" for index in range(SEED_KEYS)]
    for start in range(0, SEED_KEYS, SEED_CHUNK):
        chunk = keys[start:start + SEED_CHUNK]
        operations = [
            {"namespace": NAMESPACE, "key": key, "delta": 1}
            for key in chunk
        ]
        body = {
            "idempotency_key": f"seed-{start // SEED_CHUNK}",
            "operations": operations,
        }

        def valid(payload: dict, expected: int = len(operations)) -> bool:
            results = payload.get("results")
            return isinstance(results, list) and len(results) == expected

        _, payload, _, error = _request(
            client, "POST", "/v1/counters/apply",
            body=body, retries=retries, validator=valid)
        if payload is None:
            raise RuntimeError(
                f"seed: чанк {start // SEED_CHUNK} не создан: {error}")
    return keys


def run_load(base_url: str, seconds: int, threads: int, read_ratio: float,
             out: str, retries: int = 3) -> dict:
    """Гонять нагрузку seconds секунд, писать per-second CSV; вернуть сводку."""
    if seconds < 1:
        raise ValueError("seconds должен быть >= 1")
    if threads < 1:
        raise ValueError("threads должен быть >= 1")
    if not 0.0 <= read_ratio <= 1.0:
        raise ValueError("read_ratio должен быть в диапазоне 0..1")
    if retries < 0:
        raise ValueError("retries должен быть >= 0")

    base_url = base_url.rstrip("/")
    out_path = Path(out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    summary_path = out_path.with_suffix(".summary.json")

    limits = httpx.Limits(max_connections=threads * 2,
                          max_keepalive_connections=threads)
    seed_client = httpx.Client(
        base_url=base_url, timeout=10, headers=HEADERS, limits=limits)
    with seed_client:
        keys = _seed_keys(seed_client, retries)

    metrics_client = httpx.Client(base_url=base_url, timeout=5)
    before_metrics = _scrape_metrics(metrics_client)

    stop = threading.Event()
    lock = threading.Lock()
    buckets = {}  # second_index -> list[(kind, latency_ms, ok)]
    upstreams = {}
    stats = {"retried_operations": 0}
    start_mono = time.monotonic()
    start_epoch = time.time()

    def record(kind: str, latency_ms: float, ok: bool) -> None:
        index = int(time.monotonic() - start_mono)
        with lock:
            buckets.setdefault(index, []).append((kind, latency_ms, ok))

    def record_upstream(response: httpx.Response | None) -> None:
        """Собрать X-Upstream: несколько адресов через запятую — был retry."""
        if response is None:
            return
        raw = response.headers.get("X-Upstream", "")
        addresses = [part.strip() for part in raw.split(",") if part.strip()]
        if not addresses:
            return
        with lock:
            for address in addresses:
                upstreams[address] = upstreams.get(address, 0) + 1

    def read_operation(client: httpx.Client,
                       rng: random.Random) -> tuple[bool, int]:
        """Batch-чтение 10 случайных ключей; вернуть (ok, attempts)."""
        batch = rng.sample(keys, BATCH_READ)
        params = {"namespace": NAMESPACE, "keys": ",".join(batch)}

        def valid(payload: dict, expected: int = BATCH_READ) -> bool:
            items = payload.get("items")
            return isinstance(items, list) and len(items) == expected

        response, payload, attempts, _ = _request(
            client, "GET", "/v1/counters", params=params,
            retries=retries, validator=valid)
        record_upstream(response)
        return payload is not None, attempts

    def write_operation(client: httpx.Client,
                        rng: random.Random) -> tuple[bool, int]:
        """apply delta=+1 с уникальным idempotency_key; вернуть (ok, attempts)."""
        key = rng.choice(keys)
        body = {
            "idempotency_key": f"load-{uuid.uuid4().hex}",
            "operations": [
                {"namespace": NAMESPACE, "key": key, "delta": 1},
            ],
        }

        def valid(payload: dict) -> bool:
            results = payload.get("results")
            return isinstance(results, list) and len(results) == 1

        response, payload, attempts, _ = _request(
            client, "POST", "/v1/counters/apply",
            body=body, retries=retries, validator=valid)
        record_upstream(response)
        return payload is not None, attempts

    worker_errors = []

    def worker(thread_index: int) -> None:
        """Поток-нагрузчик: фатальная ошибка фиксируется и завершает поток."""
        try:
            rng = random.Random(1000 + thread_index)
            client_limits = httpx.Limits(
                max_connections=4, max_keepalive_connections=2)
            with httpx.Client(
                    base_url=base_url, timeout=10, headers=HEADERS,
                    limits=client_limits) as client:
                while not stop.is_set():
                    kind = "read" if rng.random() < read_ratio else "write"
                    started = time.perf_counter()
                    try:
                        if kind == "read":
                            ok, attempts = read_operation(client, rng)
                        else:
                            ok, attempts = write_operation(client, rng)
                    except Exception:  # noqa: BLE001 — неожиданный сбой = ошибка
                        ok, attempts = False, 1
                    latency_ms = (time.perf_counter() - started) * 1000
                    if ok and attempts > 1:
                        with lock:
                            stats["retried_operations"] += 1
                    record(kind, latency_ms, ok)
        except Exception as exc:  # noqa: BLE001 — поток не должен умирать молча
            with lock:
                worker_errors.append(
                    f"worker {thread_index}: {type(exc).__name__}: {exc}")
            record("error", 0.0, False)

    workers = [
        threading.Thread(target=worker, args=(index,), daemon=True)
        for index in range(threads)
    ]
    for thread in workers:
        thread.start()

    totals = {"total": 0, "read": 0, "write": 0, "errors": 0}
    all_latencies = []
    prev_metrics = before_metrics

    def flush(writer, second: int, events: list) -> None:
        """Записать строку за секунду: латентности, ошибки, cache-дельты."""
        nonlocal prev_metrics
        reads = [event for event in events if event[0] == "read"]
        writes = [event for event in events if event[0] == "write"]
        latencies = [event[1] for event in events]
        errors = sum(1 for event in events if not event[2])
        all_latencies.extend(latencies)
        totals["total"] += len(events)
        totals["read"] += len(reads)
        totals["write"] += len(writes)
        totals["errors"] += errors

        current_metrics = _scrape_metrics(metrics_client)
        hits_delta = misses_delta = 0
        if current_metrics is not None and prev_metrics is not None:
            hits_delta = max(
                0, int(current_metrics["hits"] - prev_metrics["hits"]))
            misses_delta = max(
                0, int(current_metrics["misses"] - prev_metrics["misses"]))
        if current_metrics is not None:
            prev_metrics = current_metrics

        ts = datetime.fromtimestamp(
            start_epoch + second, tz=timezone.utc).isoformat()
        writer.writerow([
            ts, len(events), len(reads), len(writes),
            round(_percentile(latencies, 0.50), 2),
            round(_percentile(latencies, 0.95), 2),
            errors, hits_delta, misses_delta,
        ])

    with out_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(CSV_HEADER)
        handle.flush()

        last_events = []
        for second in range(seconds):
            # Абсолютный дедлайн: запись CSV не должна сдвигать окна.
            delay = start_mono + second + 1 - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            with lock:
                events = buckets.pop(second, [])
            if second < seconds - 1:
                flush(writer, second, events)
                handle.flush()
            else:
                # Последнюю секунду придержим и добавим остаток после stop.
                last_events = events

        stop.set()
        # Каждый HTTP-запрос ограничен timeout; join без таймаута гарантирует,
        # что хвостовые операции попадут в buckets до финального flush.
        for thread in workers:
            thread.join()
        with lock:
            worker_failures = list(worker_errors)
            for index in sorted(buckets):
                last_events.extend(buckets.pop(index))
        flush(writer, seconds - 1, last_events)
        handle.flush()

    metrics_client.close()

    final_metrics = prev_metrics
    cache_hits_delta = cache_misses_delta = cache_failures_delta = None
    cache_hit_ratio = None
    if before_metrics is not None and final_metrics is not None:
        cache_hits_delta = max(
            0, int(final_metrics["hits"] - before_metrics["hits"]))
        cache_misses_delta = max(
            0, int(final_metrics["misses"] - before_metrics["misses"]))
        cache_failures_delta = max(
            0, int(final_metrics["failures"] - before_metrics["failures"]))
        lookups = cache_hits_delta + cache_misses_delta
        if lookups > 0:
            cache_hit_ratio = round(cache_hits_delta / lookups, 4)

    summary = {
        "base_url": base_url,
        "seconds": seconds,
        "threads": threads,
        "read_ratio": read_ratio,
        "retries": retries,
        "keys_seeded": len(keys),
        "workers": len(workers),
        "worker_failures": len(worker_failures),
        "total": totals["total"],
        "read_requests": totals["read"],
        "write_requests": totals["write"],
        "errors": totals["errors"],
        "retried_operations": stats["retried_operations"],
        "avg_rps": round(totals["total"] / seconds, 2),
        "p50_ms": round(_percentile(all_latencies, 0.50), 2),
        "p95_ms": round(_percentile(all_latencies, 0.95), 2),
        "cache_hits_delta": cache_hits_delta,
        "cache_misses_delta": cache_misses_delta,
        "cache_failures_delta": cache_failures_delta,
        "cache_hit_ratio": cache_hit_ratio,
        "upstreams": dict(sorted(
            upstreams.items(), key=lambda item: -item[1])),
        "started_at": datetime.fromtimestamp(
            start_epoch, tz=timezone.utc).isoformat(),
        "csv": str(out_path),
        "summary_json": str(summary_path),
    }
    summary_path.write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    if worker_failures:
        raise RuntimeError(
            "потоки нагрузки завершились с ошибкой: "
            + "; ".join(worker_failures))
    if totals["total"] == 0:
        raise RuntimeError("нагрузка не выполнила ни одной операции")
    return summary


def main() -> int:
    """CLI нагрузки; exit 0 только при нуле ошибок."""
    parser = argparse.ArgumentParser(
        description="Read-heavy нагрузка на сервис счётчиков")
    parser.add_argument("--base-url", default="http://localhost:8081",
                        help="вход counter (по умолчанию http://localhost:8081)")
    parser.add_argument("--seconds", type=int, default=90)
    parser.add_argument("--threads", type=int, default=16)
    parser.add_argument("--read-ratio", type=float, default=0.9)
    parser.add_argument("--out", default="scripts/data/counter_load.csv")
    parser.add_argument("--retries", type=int, default=3)
    args = parser.parse_args()

    try:
        summary = run_load(
            args.base_url, args.seconds, args.threads,
            args.read_ratio, args.out, args.retries)
    except (ValueError, RuntimeError, httpx.HTTPError) as exc:
        print(f"ошибка нагрузки: {exc}")
        return 1
    return 0 if summary["errors"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
