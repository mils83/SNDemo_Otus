# -*- coding: utf-8 -*-
"""Сверка счётчиков с источниками истины и починка значений через CAS.

Запуск в контейнере app:
    docker compose exec app python scripts/reconcile_counters.py \
        --namespace unread --user-id 5
    docker compose exec app python scripts/reconcile_counters.py \
        --namespace unread --user-id 5 --fix
    docker compose exec app python scripts/reconcile_counters.py \
        --namespace posts --all --fix

Unread: истина — Tarantool (`read_state`/`messages`). Перед сверкой ждём,
пока relay раздренирует `counter_outbox`: иначе сценарий «increment ещё в
outbox → сверка выставила абсолютное значение → relay применил increment»
даст двойной учёт. С `--fix` outbox перепроверяется перед починкой, и при
появлении pending снимок пересобирается. Это не freeze: сверку запускают при
низком трафике, иначе события после повторной проверки останутся вне снимка.
`--no-wait` — аварийный ручной режим.

Posts: истина — таблица `posts` в Citus, обновление счётчика в API
best-effort, поэтому перед сверкой выдерживается пауза `--settle-seconds`
(больше `COUNTER_TIMEOUT`), чтобы не перезаписать летящий вызов.

Вывод: таблица в stdout, JSON в `--out`. `counter_drift` — поле отчёта
(число расхождений до починки), не live-метрика counter-сервиса. Exit 1,
если drift остался после прогона.
"""
import argparse
import json
import os
import sys
import time
import uuid
from pathlib import Path

# До импорта chat.store: контейнер app не получает TARANTOOL_NODES из compose.
os.environ.setdefault("TARANTOOL_NODES", "tarantool-1:3301,tarantool-2:3301")
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import counter_client
from chat import store
from database import get_db_connection, put_db_connection

WAIT_OUTBOX_POLL = 0.5
# Лимит counter-сервиса на batch-чтение (MAX_BATCH_KEYS).
BATCH_SIZE = 100
# Попытки CAS при конкурентном изменении счётчика (409).
CAS_ATTEMPTS = 3


def compare_counters(expected: dict[str, int], actual: dict[str, int]) -> list[dict]:
    """Расхождения expected vs actual; отсутствующий actual считается нулём."""
    details = []
    for key in sorted(expected):
        expected_value = int(expected[key])
        actual_value = int(actual.get(key) or 0)
        if expected_value != actual_value:
            details.append({
                "key": key,
                "expected": expected_value,
                "actual": actual_value,
            })
    return details


def wait_outbox(timeout: float = 30, no_wait: bool = False) -> bool:
    """Дождаться пустого counter_outbox на всех узлах Tarantool.

    True — outbox пуст (или ожидание отключено), False — таймаут.
    """
    if no_wait:
        return True
    deadline = time.monotonic() + timeout
    while True:
        pending = sum(
            store.outbox_pending_count(node_index)
            for node_index in range(len(store.NODES))
        )
        if pending == 0:
            return True
        if time.monotonic() >= deadline:
            print(
                f"counter_outbox не опустел за {timeout:g} c "
                f"(pending={pending}): сверка отменена",
                file=sys.stderr,
            )
            return False
        time.sleep(WAIT_OUTBOX_POLL)


def read_counters(namespace: str, keys: list[str]) -> dict[str, dict]:
    """Batch-чтение счётчиков порциями по лимиту counter-сервиса.

    fresh=True: сверка не должна опираться на кэш, который мог отстать от
    PostgreSQL (например, после сбоя Redis).
    """
    items = {}
    for start in range(0, len(keys), BATCH_SIZE):
        chunk = keys[start:start + BATCH_SIZE]
        for item in counter_client.get_many(namespace, chunk, fresh=True):
            items[item["key"]] = item
    return items


def _conflict_current(exc) -> dict | None:
    """Достать current из 409 version_conflict; None — тело без current."""
    payload = exc.payload if isinstance(exc.payload, dict) else {}
    detail = payload.get("detail")
    if not isinstance(detail, dict):
        return None
    current = detail.get("current")
    if not isinstance(current, dict):
        return None
    try:
        return {
            "value": int(current.get("value") or 0),
            "version": int(current.get("version") or 0),
            "exists": bool(current.get("exists", True)),
        }
    except (TypeError, ValueError):
        return None


def fix_counter(namespace: str, key: str, value: int, current: dict) -> bool:
    """Выставить значение через PUT с expected_version.

    При 409 (version conflict) authoritative-версия берётся из тела ответа
    (`detail.current`); если тела нет — свежее чтение из PostgreSQL. Попытка
    повторяется: между чтением и записью счётчик мог изменить relay/producer.
    """
    expected_version = int(current.get("version") or 0)
    for attempt in range(1, CAS_ATTEMPTS + 1):
        try:
            counter_client.set_value(
                namespace,
                key,
                value,
                f"reconcile-{uuid.uuid4().hex}",
                expected_version=expected_version,
            )
            return True
        except counter_client.CounterRejected as exc:
            if exc.status_code != 409 or attempt == CAS_ATTEMPTS:
                print(
                    f"не удалось выставить {namespace}:{key}={value}: {exc}",
                    file=sys.stderr,
                )
                return False
            conflict = _conflict_current(exc)
            if conflict is not None:
                expected_version = conflict["version"]
            else:
                fresh = counter_client.get_one(namespace, key, fresh=True)
                expected_version = int(fresh.get("version") or 0)
        except counter_client.CounterUnavailable as exc:
            print(
                f"counter недоступен при починке {namespace}:{key}: {exc}",
                file=sys.stderr,
            )
            return False
    return False


def unread_expected(user_id: int) -> dict[str, int]:
    """Ожидаемые unread-значения: total и каждый диалог из Tarantool."""
    data = store.actual_unread_all(user_id)
    expected = {f"{user_id}:total": int(data["total"])}
    for dialog in data["dialogs"]:
        expected[f"{user_id}:{dialog['dialog_id']}"] = int(dialog["unread"])
    return expected


def unread_expected_stable(
    user_id: int, fix: bool = False, no_wait: bool = False
) -> dict[str, int]:
    """Снимок unread с защитой от гонки с relay.

    Сначала ждём пустой outbox и строим expected. Для --fix дополнительно
    перепроверяем outbox перед починкой и при необходимости пересобираем
    снимок. Это не freeze: событие, пришедшее после повторной проверки, может
    остаться вне снимка, поэтому сверку запускают при низком трафике.
    """
    if not wait_outbox(timeout=30, no_wait=no_wait):
        raise RuntimeError("counter_outbox не пуст: сверка unread отменена")
    expected = unread_expected(user_id)
    if fix and not no_wait:
        if not wait_outbox(timeout=5):
            raise RuntimeError(
                "counter_outbox не пуст перед fix: сверка отменена"
            )
        # Между первым снимком и проверкой relay мог доставить события —
        # пересобираем expected уже после дренажа.
        expected = unread_expected(user_id)
    return expected


def posts_expected(user_id: int | None = None) -> dict[str, int]:
    """Ожидаемые posts-значения: COUNT(*) по авторам (или одному автору)."""
    sql = "SELECT author_user_id, count(*) AS n FROM posts"
    params: tuple = ()
    if user_id is not None:
        sql += " WHERE author_user_id = %s"
        params = (user_id,)
    sql += " GROUP BY author_user_id"
    conn = get_db_connection()
    cursor = conn.cursor()
    try:
        cursor.execute(sql, params)
        rows = cursor.fetchall()
    finally:
        cursor.close()
        put_db_connection(conn)
    expected = {str(row["author_user_id"]): int(row["n"]) for row in rows}
    if user_id is not None:
        # У автора может не быть постов: счётчик всё равно должен быть 0.
        expected.setdefault(str(user_id), 0)
    else:
        # --all: SQL не видит авторов без постов. Существующие posts:* всё
        # равно сверяем и выставляем 0, иначе «зависший» счётчик не чинится.
        # Листинг counter ограничен 1000 ключами (MAX_LIMIT сервиса).
        for item in counter_client.list_counters("posts", "", limit=1000):
            key = str(item.get("key") or "")
            if key:
                expected.setdefault(key, 0)
    return expected


def reconcile(namespace: str, expected: dict[str, int],
              fix: bool = False) -> dict:
    """Сверить expected с counter; с fix — выставить и перепроверить."""
    items = read_counters(namespace, sorted(expected))
    actual = {key: int(item.get("value") or 0) for key, item in items.items()}
    details = compare_counters(expected, actual)
    for detail in details:
        detail["fixed"] = False

    fixed = 0
    if fix:
        for detail in details:
            current = items.get(detail["key"]) or {
                "value": 0, "version": 0, "exists": False}
            ok = fix_counter(
                namespace, detail["key"], detail["expected"], current)
            detail["fixed"] = ok
            fixed += int(ok)
        # Exit-код должен отражать фактическое состояние после починки.
        items_after = read_counters(namespace, sorted(expected))
        actual_after = {
            key: int(item.get("value") or 0) for key, item in items_after.items()
        }
        remaining = len(compare_counters(expected, actual_after))
    else:
        remaining = len(details)

    return {
        "namespace": namespace,
        "checked": len(expected),
        # counter_drift — результат офлайн-сверки, не метрика сервиса.
        "counter_drift": len(details),
        "drifted": len(details),
        "fixed": fixed,
        "remaining": remaining,
        "details": details,
    }


def _print_table(rows: list[tuple], headers: tuple) -> None:
    """Простая ASCII-таблица без внешних зависимостей."""
    widths = [len(header) for header in headers]
    for row in rows:
        for index, cell in enumerate(row):
            widths[index] = max(widths[index], len(str(cell)))
    border = "+" + "+".join("-" * (width + 2) for width in widths) + "+"
    print(border)
    print("| " + " | ".join(
        str(header).ljust(widths[index])
        for index, header in enumerate(headers)) + " |")
    print(border)
    for row in rows:
        print("| " + " | ".join(
            str(cell).ljust(widths[index])
            for index, cell in enumerate(row)) + " |")
    print(border)


def print_summary(result: dict) -> None:
    """Таблица сверки: сводка и расхождения."""
    print(
        f"namespace={result['namespace']} checked={result['checked']} "
        f"drifted={result['drifted']} fixed={result['fixed']} "
        f"remaining={result['remaining']} "
        f"counter_drift={result['counter_drift']}"
    )
    rows = [
        (detail["key"], detail["expected"], detail["actual"],
         "да" if detail.get("fixed") else "нет")
        for detail in result["details"]
    ]
    if rows:
        _print_table(rows, ("key", "expected", "actual", "fixed"))
    else:
        print("расхождений нет")


def parse_args(argv=None):
    """CLI сверки: namespace, выбор пользователя/всех, fix/wait/settle/out."""
    parser = argparse.ArgumentParser(
        description="Сверка счётчиков с источниками истины")
    parser.add_argument("--namespace", required=True, choices=("unread", "posts"))
    parser.add_argument("--user-id", type=int)
    parser.add_argument("--all", action="store_true", dest="all_users",
                        help="все авторы постов (только для posts)")
    parser.add_argument("--fix", action="store_true",
                        help="выставить ожидаемые значения с CAS")
    parser.add_argument("--no-wait", action="store_true",
                        help="не ждать пустой counter_outbox (unread)")
    parser.add_argument("--settle-seconds", type=float, default=2.0,
                        help="пауза перед сверкой posts (по умолчанию 2 с)")
    parser.add_argument("--out", help="записать JSON-отчёт в файл")
    args = parser.parse_args(argv)

    if args.namespace == "unread":
        if args.user_id is None:
            parser.error("--namespace unread требует --user-id")
        if args.all_users:
            parser.error("--all применим только к --namespace posts")
    else:
        if args.user_id is None and not args.all_users:
            parser.error("--namespace posts требует --user-id или --all")
        if args.user_id is not None and args.all_users:
            parser.error("--user-id и --all взаимоисключающие")
    return args


def run(args) -> dict:
    """Выполнить сверку по разобранным аргументам и вернуть отчёт."""
    if args.namespace == "unread":
        expected = unread_expected_stable(
            args.user_id, fix=args.fix, no_wait=args.no_wait
        )
        user_id = args.user_id
    else:
        if args.settle_seconds > 0:
            time.sleep(args.settle_seconds)
        expected = posts_expected(None if args.all_users else args.user_id)
        user_id = None if args.all_users else args.user_id
    result = reconcile(args.namespace, expected, fix=args.fix)
    result["user_id"] = user_id
    return result


def main(argv=None) -> int:
    args = parse_args(argv)
    try:
        result = run(args)
    except (counter_client.CounterUnavailable,
            counter_client.CounterRejected,
            store.BackendUnavailable) as exc:
        print(f"ошибка counter/Tarantool: {exc}", file=sys.stderr)
        return 1
    except Exception as exc:
        print(f"ошибка сверки: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1

    print_summary(result)
    if args.out:
        out = Path(args.out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(
            json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"json: {out}")
    return 0 if result["remaining"] == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
