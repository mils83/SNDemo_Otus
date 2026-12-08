# -*- coding: utf-8 -*-
"""Перенос истории диалогов из Citus (messages) в Tarantool через UDF.

    docker compose exec app python scripts/migrate_dialogs.py

Читает распределённую messages с координатора батчами по id, вызывает
`dialog_import` (upsert по id) и сверяет результат с `dialog_count`.
Повторный запуск безопасен: уже перенесённые сообщения заменяются теми же
данными, sequence в Tarantool не уменьшается.
"""
import argparse
import os
import sys

import tarantool

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from database import get_db_connection, put_db_connection

TARANTOOL_HOST = os.getenv("TARANTOOL_HOST", "localhost")
TARANTOOL_PORT = int(os.getenv("TARANTOOL_PORT", "3301"))
TARANTOOL_USER = os.getenv("TARANTOOL_USER", "dialog")
TARANTOOL_PASSWORD = os.getenv("TARANTOOL_PASSWORD", "dialog")

SOURCE_SQL = (
    "SELECT id, sender_id, recipient_id, text, "
    "extract(epoch FROM created_at) AS created_at "
    "FROM messages WHERE id > %s ORDER BY id LIMIT %s"
)


def tt_call(conn, name: str, args: tuple):
    response = conn.call(name, args)
    data = getattr(response, "data", None)
    return data if data is not None else (response.body or [])


def tt_count(conn) -> int:
    payload = tt_call(conn, "dialog_count", ())
    return int(payload[0]["count"]) if payload else 0


def fetch_batch(cursor, last_id: int, batch: int) -> list:
    cursor.execute(SOURCE_SQL, (last_id, batch))
    return cursor.fetchall()


def check_sample(tt_conn, rows: list) -> None:
    """Сверка одного диалога: порядок и тексты должны совпасть."""
    if not rows:
        return
    dialog = rows[0]
    a, b = dialog["sender_id"], dialog["recipient_id"]
    expected = []
    for row in rows:
        if {row["sender_id"], row["recipient_id"]} == {a, b}:
            expected.append(row["text"])
    payload = tt_call(tt_conn, "dialog_list", (a, b))
    actual = [m["text"] for m in (payload[0] if payload else [])]
    assert actual == expected, f"диалог {a}:{b}: {actual} != {expected}"


def main() -> None:
    parser = argparse.ArgumentParser(description="Миграция сообщений Citus → Tarantool")
    parser.add_argument("--batch", type=int, default=1000)
    parser.add_argument("--limit", type=int, default=None,
                        help="перенести не более N сообщений (для проверки)")
    args = parser.parse_args()

    tt_conn = tarantool.connect(
        host=TARANTOOL_HOST, port=TARANTOOL_PORT,
        user=TARANTOOL_USER, password=TARANTOOL_PASSWORD,
    )
    before = tt_count(tt_conn)

    conn = get_db_connection()
    cursor = conn.cursor()
    last_id = 0
    imported = 0
    sample_rows = []
    try:
        while True:
            rows = fetch_batch(cursor, last_id, args.batch)
            if not rows:
                break
            payload = [
                {
                    "id": r["id"],
                    "sender": r["sender_id"],
                    "recipient": r["recipient_id"],
                    "text": r["text"],
                    "created_at": float(r["created_at"]),
                }
                for r in rows
            ]
            result = tt_call(tt_conn, "dialog_import", (payload,))
            imported += int(result[0]["imported"]) if result else 0
            last_id = rows[-1]["id"]
            if not sample_rows:
                sample_rows = [dict(r) for r in rows[:50]]
            if args.limit and imported >= args.limit:
                break
            print(f"перенесено: {imported}, последний id: {last_id}")
    finally:
        cursor.close()
        put_db_connection(conn)

    if imported == 0:
        print("нечего переносить")
        tt_conn.close()
        return

    check_sample(tt_conn, sample_rows)
    after = tt_count(tt_conn)
    assert after >= before, f"число сообщений уменьшилось: {before} -> {after}"
    assert after >= imported, f"в Tarantool {after} сообщений, импортировано {imported}"
    print(f"PASS: импортировано {imported}, в Tarantool было {before}, стало {after}")
    tt_conn.close()


if __name__ == "__main__":
    main()
