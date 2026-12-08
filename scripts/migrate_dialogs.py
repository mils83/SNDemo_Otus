# -*- coding: utf-8 -*-
"""Перенос истории диалогов из Citus (messages) в Tarantool через UDF.

    docker compose exec app python scripts/migrate_dialogs.py [--limit N]

Читает распределённую messages с координатора батчами по id, вызывает
`dialog_import` (upsert по id), проверяет существование импортированных id
через `dialog_has` и сверяет полный диалог через `dialog_list`.
Повторный запуск безопасен: строки заменяются по id, sequence не уменьшается.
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
DIALOG_SQL = (
    "SELECT sender_id, recipient_id, text FROM messages "
    "WHERE dialog_id = %s ORDER BY id"
)


def tt_call(conn, name: str, args: tuple):
    response = conn.call(name, args)
    data = getattr(response, "data", None)
    return data if data is not None else (response.body or [])


def tt_count(conn) -> int:
    payload = tt_call(conn, "dialog_count", ())
    return int(payload[0]["count"]) if payload else 0


def tt_has(conn, message_id: int) -> bool:
    payload = tt_call(conn, "dialog_has", (message_id,))
    return bool(payload[0]["exists"]) if payload else False


def fetch_batch(cursor, last_id: int, batch: int) -> list:
    cursor.execute(SOURCE_SQL, (last_id, batch))
    return cursor.fetchall()


def check_dialog(cursor, tt_conn, dialog_key: str) -> None:
    """Полная сверка одного диалога: отправители, получатели и тексты."""
    cursor.execute(DIALOG_SQL, (dialog_key,))
    source = [(str(r["sender_id"]), str(r["recipient_id"]), r["text"])
              for r in cursor.fetchall()]
    if not source:
        return
    a, b = int(source[0][0]), int(source[0][1])
    payload = tt_call(tt_conn, "dialog_list", (a, b))
    actual = [(m["from"], m["to"], m["text"]) for m in (payload[0] if payload else [])]
    assert actual == source, f"диалог {dialog_key}: перенос не совпал"
    print(f"сверен диалог {dialog_key}: {len(source)} сообщений")


def main() -> None:
    parser = argparse.ArgumentParser(description="Миграция сообщений Citus → Tarantool")
    parser.add_argument("--batch", type=int, default=1000)
    parser.add_argument("--limit", type=int, default=None,
                        help="перенести не более N сообщений (для проверки)")
    args = parser.parse_args()

    tt_conn = tarantool.Connection(
        host=TARANTOOL_HOST, port=TARANTOOL_PORT,
        user=TARANTOOL_USER, password=TARANTOOL_PASSWORD,
        connection_timeout=3, socket_timeout=10,
    )
    try:
        before = tt_count(tt_conn)
        conn = get_db_connection()
        cursor = conn.cursor()
        last_id = 0
        imported = 0
        verified = set()
        sample_dialog = None
        try:
            while True:
                batch = args.batch
                if args.limit is not None:
                    batch = min(batch, args.limit - imported)
                    if batch <= 0:
                        break
                rows = fetch_batch(cursor, last_id, batch)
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
                for row in rows:
                    verified.add(row["id"])
                    assert tt_has(tt_conn, row["id"]), \
                        f"id {row['id']} не найден в Tarantool после импорта"
                if sample_dialog is None:
                    sample_dialog = f"{min(rows[0]['sender_id'], rows[0]['recipient_id'])}:" \
                                    f"{max(rows[0]['sender_id'], rows[0]['recipient_id'])}"
                after_batch = tt_count(tt_conn)
                assert after_batch >= len(verified), \
                    f"в Tarantool {after_batch} < проверенных {len(verified)}"
                print(f"перенесено: {imported}, последний id: {last_id}")
            if imported == 0:
                print("нечего переносить")
                return
            check_dialog(cursor, tt_conn, sample_dialog)
        finally:
            cursor.close()
            put_db_connection(conn)

        after = tt_count(tt_conn)
        assert after >= before, f"число сообщений уменьшилось: {before} -> {after}"
        assert len(verified) == imported, \
            f"проверено {len(verified)} id из {imported}"
        print(f"PASS: импортировано {imported}, проверено {len(verified)}, "
              f"в Tarantool было {before}, стало {after}")
    finally:
        tt_conn.close()


if __name__ == "__main__":
    main()
