# -*- coding: utf-8 -*-
"""Сквозная проверка сервиса счётчиков на стенде.

Запуск в контейнере app:
    docker compose exec -T app python scripts/verify_counters.py

Сценарии (спека, разделы 15 и 19):
    1. A/B через app, N сообщений A→B: unread у B растёт, read обнуляет
       диалог и total;
    2. повторный read не уменьшает дважды, повторный apply с тем же
       idempotency_key не удваивает значение;
    3. регистронезависимость ключей: apply CaseKey, чтение casekey;
    4. batch-чтение, листинг по prefix и 401 без/с неверным service token;
    5. posts: создание поста +1, удаление -1;
    6. reconciliation: порча unread → drift → --fix → 0 drift;
    7. GET /healthz counter и X-Upstream через Nginx :8081.

Адреса и токен берутся из env: BASE_URL, CHAT_URL, COUNTER_URL,
COUNTER_API_TOKEN, COUNTER_NGINX_URL. Exit code 0 только если все сценарии
PASS; по каждому печатается PASS/FAIL.
"""
import os
import re
import subprocess
import sys
import time
import traceback
import uuid
from pathlib import Path

# До импорта chat.store: контейнер app не получает TARANTOOL_NODES из compose.
os.environ.setdefault("TARANTOOL_NODES", "tarantool-1:3301,tarantool-2:3301")
ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import httpx

import counter_client
import dialogs

BASE_URL = os.getenv("BASE_URL", "http://localhost:8000").rstrip("/")
CHAT_URL = os.getenv("CHAT_URL", "http://chat:8000").rstrip("/")
NGINX_URL = os.getenv("COUNTER_NGINX_URL", "http://nginx:8081").rstrip("/")
PASSWORD = "testpass123"
MESSAGES = 5
POLL_INTERVAL = 0.25
WAIT_TIMEOUT = 30.0

app_api = httpx.Client(base_url=BASE_URL, timeout=30)
chat_api = httpx.Client(base_url=CHAT_URL, timeout=30)


# --- Общие помощники --------------------------------------------------------

def register(prefix: str) -> dict:
    """Зарегистрировать пользователя через монолит и получить JWT."""
    username = f"{prefix}_{uuid.uuid4().hex[:10]}"
    response = app_api.post("/user/register", json={
        "username": username,
        "password": PASSWORD,
        "first_name": "Счётчик",
        "last_name": "Тестов",
        "birth_date": "1990-01-01",
        "gender": "male",
    })
    assert response.status_code == 201, \
        f"register: {response.status_code} {response.text}"
    login = app_api.post(
        "/login", data={"username": username, "password": PASSWORD})
    assert login.status_code == 200, \
        f"login: {login.status_code} {login.text}"
    return {
        "id": int(response.json()["id"]),
        "username": username,
        "token": login.json()["access_token"],
    }


def auth(token: str) -> dict:
    """Заголовок Authorization с JWT пользователя."""
    return {"Authorization": f"Bearer {token}"}


def wait_counter(namespace: str, key: str, expected: int,
                 timeout: float = WAIT_TIMEOUT) -> dict:
    """Ждать значения счётчика: relay доставляет outbox асинхронно."""
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        item = counter_client.get_one(namespace, key)
        last = int(item.get("value") or 0)
        if last == expected:
            return item
        time.sleep(POLL_INTERVAL)
    raise AssertionError(
        f"{namespace}:{key}: ожидалось {expected}, последнее значение {last}")


def wait_until(func, predicate, description: str,
               timeout: float = WAIT_TIMEOUT):
    """Опрашивать func до выполнения predicate; вернуть последний результат."""
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = func()
        if predicate(last):
            return last
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"{description}: не дождались за {timeout:g} c, "
                         f"последнее значение {last!r}")


def send_message(token: str, peer_id: int, text: str) -> dict:
    """Отправить сообщение через chat v1; вернуть разобранный ответ."""
    response = chat_api.post(
        f"/v1/dialogs/{peer_id}/messages",
        json={"text": text}, headers=auth(token))
    assert response.status_code == 201, \
        f"send: {response.status_code} {response.text}"
    return response.json()


def get_unread(token: str, peer_id: int) -> dict:
    """GET unread диалога от имени текущего пользователя."""
    response = chat_api.get(
        f"/v1/dialogs/{peer_id}/unread", headers=auth(token))
    assert response.status_code == 200, \
        f"unread: {response.status_code} {response.text}"
    return response.json()


def get_total_unread(token: str) -> dict:
    """GET суммарного unread пользователя."""
    response = chat_api.get("/v1/users/me/unread", headers=auth(token))
    assert response.status_code == 200, \
        f"total unread: {response.status_code} {response.text}"
    return response.json()


def mark_read(token: str, peer_id: int) -> dict:
    """POST read диалога; вернуть разобранный ответ."""
    response = chat_api.post(
        f"/v1/dialogs/{peer_id}/read", headers=auth(token))
    assert response.status_code == 200, \
        f"read: {response.status_code} {response.text}"
    return response.json()


def apply_delta(namespace: str, key: str, delta: int,
                idempotency_key: str) -> dict:
    """Применить одну операцию apply и вернуть результат по ключу."""
    payload = counter_client.apply(
        [{"namespace": namespace, "key": key, "delta": delta}],
        idempotency_key)
    results = payload.get("results")
    assert isinstance(results, list) and len(results) == 1, payload
    return results[0]


# --- Сценарии ---------------------------------------------------------------

def scenario_send_read() -> None:
    """A→B N сообщений: unread=N, read обнуляет диалог и total."""
    a = register("cnt_send_a")
    b = register("cnt_send_b")

    for number in range(1, MESSAGES + 1):
        send_message(a["token"], b["id"], f"verify-{number}")

    dialog = f"{b['id']}:{dialogs.dialog_id(a['id'], b['id'])}"
    total_key = f"{b['id']}:total"
    wait_counter("unread", total_key, MESSAGES)
    wait_counter("unread", dialog, MESSAGES)

    unread = get_unread(b["token"], a["id"])
    assert unread == {"unread": MESSAGES, "source": "counter"}, unread
    total = get_total_unread(b["token"])
    assert total == {"unread": MESSAGES, "source": "counter"}, total

    read = mark_read(b["token"], a["id"])
    assert read["marked"] == MESSAGES, read
    wait_counter("unread", dialog, 0)
    wait_counter("unread", total_key, 0)

    unread = get_unread(b["token"], a["id"])
    assert unread == {"unread": 0, "source": "counter"}, unread
    total = get_total_unread(b["token"])
    assert total == {"unread": 0, "source": "counter"}, total
    print(f"  A={a['id']} B={b['id']}: {MESSAGES} сообщений, "
          f"read обнулил диалог и total")


def scenario_repeat_commands() -> None:
    """Повтор read не уменьшает дважды, повтор apply не удваивает."""
    a = register("cnt_repeat_a")
    b = register("cnt_repeat_b")

    send_message(a["token"], b["id"], "repeat-1")
    wait_counter("unread", f"{b['id']}:total", 1)

    first = mark_read(b["token"], a["id"])
    assert first["marked"] == 1, first
    wait_counter("unread", f"{b['id']}:total", 0)

    second = mark_read(b["token"], a["id"])
    assert second["marked"] == 0, second
    assert second.get("outbox_id") is None, second
    # Значение не должно уехать в минус от повторного декремента.
    item = wait_counter("unread", f"{b['id']}:total", 0)
    assert int(item["value"]) == 0, item

    namespace = "verify"
    key = f"repeat-{uuid.uuid4().hex}"
    idempotency_key = f"verify-repeat-{uuid.uuid4().hex}"
    one = apply_delta(namespace, key, 1, idempotency_key)
    two = apply_delta(namespace, key, 1, idempotency_key)
    assert one["value"] == 1, one
    assert two == one, (one, two)
    assert int(counter_client.get_one(namespace, key)["value"]) == 1
    print("  повтор read: marked=0, outbox_id=None; повтор apply: value=1")


def scenario_case_insensitive() -> None:
    """apply CaseKey и чтение casekey/CASEKEY — один канонический счётчик."""
    namespace = "verify"
    suffix = uuid.uuid4().hex
    raw_key = f"CaseKey{suffix}"
    canonical = raw_key.lower()

    applied = apply_delta(
        namespace, raw_key, 1, f"verify-case-{suffix}")
    assert applied["key"] == canonical, applied
    assert int(applied["value"]) == 1, applied

    for probe in (canonical, raw_key.upper(), raw_key):
        item = counter_client.get_one(namespace, probe)
        assert item["key"] == canonical, item
        assert int(item["value"]) == 1, item

    batch = counter_client.get_many(namespace, [raw_key.upper()])
    assert len(batch) == 1, batch
    assert batch[0]["key"] == canonical, batch
    assert int(batch[0]["value"]) == 1, batch
    print(f"  {raw_key} == {canonical.upper()}: ключ {canonical}, value=1")


def scenario_batch_listing_auth() -> None:
    """Batch по keys, листинг по prefix и 401 без/с неверным токеном."""
    namespace = "verify"
    suffix = uuid.uuid4().hex
    key_a = f"batch-{suffix}-a"
    key_b = f"batch-{suffix}-b"

    payload = counter_client.apply([
        {"namespace": namespace, "key": key_a, "delta": 2},
        {"namespace": namespace, "key": key_b, "delta": 3},
    ], f"verify-batch-{suffix}")
    values = {item["key"]: int(item["value"])
              for item in payload["results"]}
    assert values == {key_a: 2, key_b: 3}, values

    # Регистр ключей в batch тоже нормализуется.
    batch = counter_client.get_many(
        namespace, [key_a.upper(), key_b.upper()])
    by_key = {item["key"]: int(item["value"]) for item in batch}
    assert by_key == {key_a: 2, key_b: 3}, by_key

    listing = counter_client.list_counters(
        namespace, prefix=f"batch-{suffix}")
    listed = {item["key"]: int(item["value"]) for item in listing}
    assert listed == {key_a: 2, key_b: 3}, listed

    url = (f"{counter_client.COUNTER_URL}/v1/counters/"
           f"{namespace}/{key_a}")
    no_token = httpx.get(url, timeout=10)
    assert no_token.status_code == 401, \
        f"без токена: {no_token.status_code} {no_token.text}"
    bad_token = httpx.get(
        url, headers={"X-Service-Token": "wrong-token"}, timeout=10)
    assert bad_token.status_code == 401, \
        f"неверный токен: {bad_token.status_code} {bad_token.text}"
    print(f"  batch={by_key}, листинг={listed}, 401 без/с неверным токеном")


def scenario_posts() -> None:
    """Создание поста даёт posts:+1, удаление -1, с poll на best-effort."""
    author = register("cnt_posts_a")
    baseline = int(counter_client.get_one(
        "posts", str(author["id"]))["value"])

    created = app_api.post(
        "/post/create", json={"text": "verify counters post"},
        headers=auth(author["token"]))
    assert created.status_code == 200, \
        f"post/create: {created.status_code} {created.text}"
    post_id = created.json()
    assert isinstance(post_id, str) and post_id, created.text

    deleted_ok = False
    try:
        wait_counter("posts", str(author["id"]), baseline + 1)
        deleted = app_api.put(
            f"/post/delete/{post_id}", headers=auth(author["token"]))
        assert deleted.status_code == 200, \
            f"post/delete: {deleted.status_code} {deleted.text}"
        deleted_ok = True
        wait_counter("posts", str(author["id"]), baseline)
    finally:
        # При падении между create и delete не оставляем мусорный пост.
        if not deleted_ok:
            app_api.put(f"/post/delete/{post_id}",
                        headers=auth(author["token"]))
    print(f"  posts:{author['id']} {baseline} -> {baseline + 1} -> {baseline}")


def parse_reconcile_output(output: str) -> dict:
    """Вытащить числовые поля сводки reconcile_counters.py."""
    fields = {}
    for name in ("checked", "drifted", "fixed", "remaining", "counter_drift"):
        match = re.search(rf"\b{name}=(\d+)", output)
        if match:
            fields[name] = int(match.group(1))
    return fields


def run_reconcile(user_id: int, fix: bool) -> subprocess.CompletedProcess:
    """Запустить scripts/reconcile_counters.py как отдельный CLI."""
    command = [
        sys.executable,
        str(ROOT / "scripts" / "reconcile_counters.py"),
        "--namespace", "unread",
        "--user-id", str(user_id),
    ]
    if fix:
        command.append("--fix")
    return subprocess.run(
        command, capture_output=True, text=True, timeout=120)


def scenario_reconcile() -> None:
    """Порча unread total → сверка находит drift → --fix → 0 drift."""
    a = register("cnt_recon_a")
    b = register("cnt_recon_b")
    send_message(b["token"], a["id"], "reconcile-1")
    total_key = f"{a['id']}:total"
    wait_counter("unread", total_key, 1)

    broken = counter_client.set_value(
        "unread", total_key, 4242, f"verify-break-{uuid.uuid4().hex}")
    assert int(broken["value"]) == 4242, broken
    assert int(counter_client.get_one(
        "unread", total_key)["value"]) == 4242

    dry = run_reconcile(a["id"], fix=False)
    dry_fields = parse_reconcile_output(dry.stdout + dry.stderr)
    assert dry.returncode == 1, \
        f"сверка без --fix: exit={dry.returncode}\n{dry.stdout}\n{dry.stderr}"
    assert dry_fields.get("drifted") == 1, dry_fields
    assert dry_fields.get("remaining") == 1, dry_fields

    fixed = run_reconcile(a["id"], fix=True)
    fix_fields = parse_reconcile_output(fixed.stdout + fixed.stderr)
    assert fixed.returncode == 0, \
        f"сверка --fix: exit={fixed.returncode}\n{fixed.stdout}\n{fixed.stderr}"
    assert fix_fields.get("drifted") == 1, fix_fields
    assert fix_fields.get("fixed") == 1, fix_fields
    assert fix_fields.get("remaining") == 0, fix_fields
    assert int(counter_client.get_one(
        "unread", total_key)["value"]) == 1

    mark_read(a["token"], b["id"])
    wait_counter("unread", total_key, 0)
    print(f"  unread:{a['id']}:total 4242 → drifted=1, fixed=1, remaining=0")


def scenario_health_upstream() -> None:
    """healthz counter и X-Upstream через Nginx :8081."""
    health = httpx.get(
        f"{counter_client.COUNTER_URL}/healthz", timeout=10)
    assert health.status_code == 200, \
        f"counter /healthz: {health.status_code} {health.text}"
    assert health.json() == {"status": "ok"}, health.text

    nginx_health = httpx.get(f"{NGINX_URL}/healthz", timeout=10)
    assert nginx_health.status_code == 200, \
        f"nginx /healthz: {nginx_health.status_code} {nginx_health.text}"
    upstream = nginx_health.headers.get("X-Upstream", "")
    assert upstream, "Nginx не вернул X-Upstream для /healthz"

    response = httpx.get(
        f"{NGINX_URL}/v1/counters/verify/upstream-probe",
        headers={"X-Service-Token": counter_client.COUNTER_API_TOKEN},
        timeout=10)
    assert response.status_code == 200, \
        f"nginx /v1: {response.status_code} {response.text}"
    assert int(response.json()["value"]) == 0, response.text
    assert response.headers.get("X-Upstream"), \
        "Nginx не вернул X-Upstream для /v1"
    print(f"  counter healthy; Nginx X-Upstream={upstream}")


def main() -> int:
    """Прогнать все сценарии; exit 0 только при полном PASS."""
    scenarios = [
        ("send→unread→read", scenario_send_read),
        ("повтор read/apply", scenario_repeat_commands),
        ("регистронезависимость", scenario_case_insensitive),
        ("batch/листинг/401", scenario_batch_listing_auth),
        ("posts ±1", scenario_posts),
        ("reconciliation drift→fix", scenario_reconcile),
        ("health/X-Upstream", scenario_health_upstream),
    ]
    failed = []
    for name, scenario in scenarios:
        print(f"--- {name}")
        try:
            scenario()
        except Exception:
            traceback.print_exc()
            print(f"FAIL {name}")
            failed.append(name)
        else:
            print(f"PASS {name}")

    print(f"итог: PASS {len(scenarios) - len(failed)}/{len(scenarios)}")
    if failed:
        print("FAILED: " + ", ".join(failed))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
