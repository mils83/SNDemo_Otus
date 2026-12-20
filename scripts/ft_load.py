"""Генератор нагрузки через Nginx для ДЗ «Отказоустойчивость приложений».

Регистрирует 20 пользователей (ftload_<uuid4>) и потоками гоняет смесь
GET /user/get/{id}, GET /user/search и POST /perf/write; каждый ~50-й
запрос потока — POST /login одной из подготовленных учёток (form-data).
Nginx добавляет в ответ X-Upstream с адресами инстансов app, обслуживших
запрос (через запятую при ретрае), поэтому сводка содержит распределение
по этим адресам.

Повторяются GET, диагностическая запись POST /perf/write и /login: до
--retries попыток с паузой 0.05 с. Повтор записи — at-least-once: если
ответ потерян после вставки, в write_test появится дубль строки, это
безвредно. Подготовка учёток повторяет регистрацию при сетевой ошибке или
HTTP 5xx, а 400 «already registered» считается успехом (запись уже
прошла, например после таймаута или 500). errors_raw — один раз на
логический запрос (сбой до успеха), errors — только запросы, не удавшиеся
после всех повторов.

CSV: ts,rps,p50_ms,p95_ms,errors_raw,errors (окна по секундам, как в
scripts/dialog_load.py; p50/p95 — по успешным запросам).
Exit code 0 только если errors == 0.

Запуск:
    python scripts/ft_load.py --seconds 90 --threads 8 \
        --out scripts/data/ft_load.csv
"""
import argparse
import base64
import csv
import json
import os
import random
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import httpx

BASE_URL = os.getenv("BASE_URL", "http://localhost:8080")
PASSWORD = "ftloadpass123"
FIRST_NAME = "Нагрузка"
LAST_NAME = "Тестова"
PREPARE_USERS = 20
LOGIN_EVERY = 50
RETRY_PAUSE = 0.05
DEFAULT_OUT = "scripts/data/ft_load.csv"


def _percentile(values: list, q: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    idx = min(len(s) - 1, int(round(q * (len(s) - 1))))
    return s[idx]


def _parse_upstream(r: httpx.Response) -> list:
    """Разобрать X-Upstream: при ретрае Nginx пишет адреса через запятую."""
    value = r.headers.get("X-Upstream", "")
    return [part.strip() for part in value.split(",") if part.strip()]


def _add_upstreams(upstreams: list, r: httpx.Response):
    """Добавить адреса ответа в копилку логического запроса без дублей.

    Адрес учитывается один раз на запрос: клиентский ретрай на тот же
    инстанс не должен раздувать by_upstream, а составной X-Upstream от
    внутренних ретраев Nginx по-прежнему даёт все свои адреса.
    """
    for addr in _parse_upstream(r):
        if addr not in upstreams:
            upstreams.append(addr)


def _jwt_uid(token: str) -> int | None:
    """Достать uid из payload JWT (токен получен от нашего же /login)."""
    try:
        payload = token.split(".")[1]
        payload += "=" * (-len(payload) % 4)
        return int(json.loads(base64.urlsafe_b64decode(payload))["uid"])
    except (IndexError, KeyError, TypeError, ValueError):
        return None


def _user_fields(username: str) -> dict:
    return {
        "username": username,
        "password": PASSWORD,
        "first_name": FIRST_NAME,
        "last_name": LAST_NAME,
        "birth_date": "1990-01-01",
        "gender": "female",
    }


def _register(client: httpx.Client, username: str,
              retries: int) -> tuple:
    """POST /user/register: сетевые ошибки и 5xx повторяем, 400 — уже создан.

    Возвращает (ok, id | None, upstreams, raw): id есть только при 201,
    при 400 его достанет вызывающий из токена; raw — был сбой до успеха.
    Повтор после 500 безопасен: если вставка всё же прошла, следующий
    ответ будет 400 «already registered», и это успех.
    """
    upstreams = []
    for attempt in range(retries + 1):
        try:
            r = client.post("/user/register", json=_user_fields(username))
        except httpx.HTTPError:
            if attempt < retries:
                time.sleep(RETRY_PAUSE)
                continue
            return False, None, upstreams, True
        _add_upstreams(upstreams, r)
        if r.status_code == 201:
            return True, r.json().get("id"), upstreams, attempt > 0
        if r.status_code == 400:
            # Вставка уже прошла (повтор после сбоя) — успех.
            return True, None, upstreams, attempt > 0
        if r.status_code >= 500 and attempt < retries:
            # 500 мог прийти после фактической вставки — повторяем.
            time.sleep(RETRY_PAUSE)
            continue
        # Прочие HTTP-коды не повторяем: POST неидемпотентен.
        return False, None, upstreams, True
    return False, None, upstreams, True


def _get(client: httpx.Client, url: str, params: dict | None,
         retries: int) -> tuple:
    """GET с повторами; вернуть (ok, upstreams, был_ли_сбой_до_успеха)."""
    upstreams = []
    for attempt in range(retries + 1):
        try:
            r = client.get(url, params=params)
        except httpx.HTTPError:
            ok = False
        else:
            _add_upstreams(upstreams, r)
            ok = r.status_code == 200
        if ok:
            return True, upstreams, attempt > 0
        if attempt < retries:
            time.sleep(RETRY_PAUSE)
    return False, upstreams, True


def _login(client: httpx.Client, username: str, retries: int) -> tuple:
    """POST /login (form-data) с повторами; читающий запрос, повтор безопасен."""
    upstreams = []
    for attempt in range(retries + 1):
        try:
            r = client.post("/login",
                            data={"username": username, "password": PASSWORD})
        except httpx.HTTPError:
            ok = False
        else:
            _add_upstreams(upstreams, r)
            ok = r.status_code == 200
        if ok:
            return True, upstreams, attempt > 0
        if attempt < retries:
            time.sleep(RETRY_PAUSE)
    return False, upstreams, True


def _write(client: httpx.Client, thread_no: int, n: int,
           retries: int) -> tuple:
    """POST /perf/write с at-least-once повторами.

    Повтор после сетевой ошибки или не-201 может дать дубль строки
    в write_test: запись диагностическая, дубль безвреден. Вернуть
    (ok, upstreams, был_ли_сбой_до_успеха).
    """
    upstreams = []
    for attempt in range(retries + 1):
        try:
            r = client.post("/perf/write",
                            json={"payload": f"ftload-{thread_no}-{n}"})
        except httpx.HTTPError:
            ok = False
        else:
            _add_upstreams(upstreams, r)
            ok = r.status_code == 201
        if ok:
            return True, upstreams, attempt > 0
        if attempt < retries:
            time.sleep(RETRY_PAUSE)
    return False, upstreams, True


def _prepare_users(base_url: str, retries: int) -> list:
    """Зарегистрировать PREPARE_USERS пользователей и получить их токены."""
    users = []
    with httpx.Client(base_url=base_url, timeout=30.0) as client:
        for _ in range(PREPARE_USERS):
            username = f"ftload_{uuid4().hex}"
            ok, uid, _, _ = _register(client, username, retries)
            if not ok:
                raise RuntimeError(
                    f"не удалось зарегистрировать {username} после повторов")
            r = client.post("/login",
                            data={"username": username, "password": PASSWORD})
            r.raise_for_status()
            token = r.json()["access_token"]
            if uid is None:
                # 400 already registered: id берём из uid в токене.
                uid = _jwt_uid(token)
            if uid is None:
                raise RuntimeError(f"не удалось определить id для {username}")
            users.append({
                "id": uid,
                "username": username,
                "token": token,
                "first_name": FIRST_NAME,
                "last_name": LAST_NAME,
            })
    return users


def run_load(base_url: str = BASE_URL, seconds: int = 60, threads: int = 8,
             retries: int = 5, out: str = DEFAULT_OUT) -> dict:
    """Гонять нагрузку seconds секунд; писать per-second CSV; вернуть сводку."""
    if seconds < 1 or threads < 1:
        raise ValueError("seconds и threads должны быть >= 1")
    if retries < 0:
        raise ValueError("retries должен быть >= 0")

    users = _prepare_users(base_url, retries)
    start = time.time()
    stop = threading.Event()
    lock = threading.Lock()
    buckets = {}  # second_index -> list[(latency_ms, ok, raw)]
    by_upstream = {}  # адрес инстанса app -> число ответов
    ops = ("get", "search", "write")

    def record(ms: float, ok: bool, raw: bool, upstreams: list):
        idx = int(time.time() - start)
        with lock:
            buckets.setdefault(idx, []).append((ms, ok, raw))
            for addr in upstreams:
                by_upstream[addr] = by_upstream.get(addr, 0) + 1

    def worker(thread_no: int, user: dict):
        rnd = random.Random()
        headers = {"Authorization": f"Bearer {user['token']}"}
        n = 0
        # Токен — общим заголовком клиента: /perf/write auth не проверяет,
        # но лишним он не будет, а GET без него получат 401.
        with httpx.Client(base_url=base_url, timeout=30.0,
                          headers=headers) as client:
            while not stop.is_set():
                n += 1
                t0 = time.perf_counter()
                if n % LOGIN_EVERY == 0:
                    # Редкий логин через Nginx: проверяем и путь /login
                    # (подготовленной учёткой, обычный form-data).
                    ok, ups, raw = _login(
                        client, rnd.choice(users)["username"], retries)
                else:
                    target = rnd.choice(users)
                    kind = ops[(n - 1) % len(ops)]
                    if kind == "get":
                        ok, ups, raw = _get(
                            client, f"/user/get/{target['id']}", None, retries)
                    elif kind == "search":
                        ok, ups, raw = _get(
                            client, "/user/search",
                            {"first_name": target["first_name"],
                             "last_name": target["last_name"]}, retries)
                    else:
                        ok, ups, raw = _write(
                            client, thread_no, n, retries)
                record((time.perf_counter() - t0) * 1000, ok, raw, ups)

    workers = [threading.Thread(target=worker,
                                args=(i, users[i % len(users)]), daemon=True)
               for i in range(threads)]
    for t in workers:
        t.start()

    out_path = Path(out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    totals = {"total": 0, "errors_raw": 0, "errors": 0}
    with out_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["ts", "rps", "p50_ms", "p95_ms",
                         "errors_raw", "errors"])

        def flush(sec: int, events: list):
            """Записать строку за секунду и учесть её в итогах."""
            lat = [e[0] for e in events if e[1]]
            er = sum(1 for e in events if e[2])
            ee = sum(1 for e in events if not e[1])
            totals["total"] += len(events)
            totals["errors_raw"] += er
            totals["errors"] += ee
            ts = datetime.fromtimestamp(start + sec, tz=timezone.utc).isoformat()
            writer.writerow([ts, len(events),
                             round(_percentile(lat, 0.50), 2),
                             round(_percentile(lat, 0.95), 2), er, ee])
            f.flush()

        last_events = []
        for sec in range(seconds):
            # Абсолютный дедлайн секунды: запись CSV не должна сдвигать
            # границы окон, иначе на длинном прогоне накапливается дрейф.
            delay = start + sec + 1 - time.time()
            if delay > 0:
                time.sleep(delay)
            with lock:
                events = buckets.pop(sec, [])
            if sec < seconds - 1:
                flush(sec, events)
            else:
                # Последнюю секунду придержим: к ней добавим остаток,
                # записанный до остановки потоков, чтобы не появлялась
                # отдельная «неполная» строка с ложным падением RPS.
                last_events = events
        # Останавливаем потоки и добираем остаток: иначе total/errors
        # расходятся с фактическими запросами.
        stop.set()
        for t in workers:
            t.join(timeout=35)
        with lock:
            for key in sorted(buckets):
                last_events.extend(buckets.pop(key))
        flush(seconds - 1, last_events)

    summary = {
        "seconds": seconds,
        "threads": threads,
        "retries": retries,
        "total": totals["total"],
        "errors_raw": totals["errors_raw"],
        "errors": totals["errors"],
        "by_upstream": dict(sorted(by_upstream.items())),
    }
    print(f"load summary: {summary}")
    print(f"CSV: {out_path}")
    return summary


def main():
    parser = argparse.ArgumentParser(
        description="Нагрузка через Nginx с повторами и учётом X-Upstream")
    parser.add_argument("--base-url", default=BASE_URL)
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--retries", type=int, default=5)
    parser.add_argument("--out", default=DEFAULT_OUT)
    args = parser.parse_args()
    summary = run_load(args.base_url, args.seconds, args.threads,
                       args.retries, args.out)
    raise SystemExit(0 if summary["errors"] == 0 else 1)


if __name__ == "__main__":
    main()
