# -*- coding: utf-8 -*-
"""Перенос истории диалогов из Citus (messages) в шардированный Tarantool.

    docker compose exec chat python scripts/migrate_dialogs.py \
        [--batch N] [--limit N] [--allow-nonempty]

Запуск — в контейнере chat: там есть TARANTOOL_NODES и доступ к Citus.
Читает распределённую messages с координатора батчами по id, раскладывает
каждую строку по узлу `chat.store.shard_index(dialogs.dialog_id(sender,
recipient))` и импортирует через UDF `dialog_import` на этом узле. После
импорта проверяет каждый id через `dialog_has` на ожидаемом узле и сверяет
`dialog_count` по узлам; выбранный диалог целиком сверяет через `dialog_list`.

Перед импортом проверяет, что все target-узлы пусты. Непустой target — отказ
с exit code 1: id, выданные чатом, могут пересечься с импортируемыми из Citus.
Повторный импорт поверх данных разрешает только явный `--allow-nonempty`;
строки при этом заменяются по id, sequence не уменьшается.
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import dialogs
from chat import store
from database import get_db_connection, put_db_connection

SOURCE_SQL = (
    "SELECT id, sender_id, recipient_id, text, "
    "extract(epoch FROM created_at) AS created_at "
    "FROM messages WHERE id > %s ORDER BY id LIMIT %s"
)
DIALOG_SQL = (
    "SELECT sender_id, recipient_id, text FROM messages "
    "WHERE dialog_id = %s AND id <= %s ORDER BY id"
)


def node_count(node_index: int) -> int:
    """Число сообщений на конкретном узле Tarantool."""
    payload = store.call_on_node(node_index, "dialog_count", ())
    return int(payload.get("count", 0))


def node_has(node_index: int, message_id: int) -> bool:
    payload = store.call_on_node(node_index, "dialog_has", (int(message_id),))
    return bool(payload.get("exists"))


def fetch_batch(cursor, last_id: int, batch: int) -> list:
    cursor.execute(SOURCE_SQL, (last_id, batch))
    return cursor.fetchall()


def group_by_node(rows: list) -> dict:
    """Разложить строки Citus по индексам узлов по каноническому dialog_id."""
    batches = {i: [] for i in range(len(store.NODES))}
    for row in rows:
        sender = int(row["sender_id"])
        recipient = int(row["recipient_id"])
        dialog_key = dialogs.dialog_id(sender, recipient)
        node_index = store.shard_index(dialog_key)
        batches[node_index].append({
            "id": int(row["id"]),
            "sender": sender,
            "recipient": recipient,
            "text": row["text"],
            "created_at": float(row["created_at"]),
        })
    return batches


def check_dialog(cursor, node_index: int, sender: int, recipient: int,
                 cutoff_id: int) -> None:
    """Полная сверка одного диалога на его узле (строки из обработанного диапазона)."""
    dialog_key = dialogs.dialog_id(sender, recipient)
    cursor.execute(DIALOG_SQL, (dialog_key, cutoff_id))
    source = [(str(r["sender_id"]), str(r["recipient_id"]), r["text"])
              for r in cursor.fetchall()]
    if not source:
        return
    payload = store.call_on_node(node_index, "dialog_list", (sender, recipient))
    # Отсекаем id, которые ещё не входили в обработанный диапазон (повторный
    # прогон с --limit после полного: в Tarantool уже лежат более новые строки).
    actual = [(m["from"], m["to"], m["text"]) for m in (payload or [])
              if int(m["id"]) <= cutoff_id]
    # v1/Tarantool отдают newest-first, Citus-выборка — хронологически.
    actual.reverse()
    assert actual == source, f"диалог {dialog_key} на узле {node_index}: перенос не совпал"
    print(f"сверен диалог {dialog_key} на узле {node_index}: {len(source)} сообщений")


def main() -> None:
    parser = argparse.ArgumentParser(description="Миграция сообщений Citus → Tarantool")
    parser.add_argument("--batch", type=int, default=1000)
    parser.add_argument("--limit", type=int, default=None,
                        help="перенести не более N сообщений (для проверки)")
    parser.add_argument("--allow-nonempty", action="store_true",
                        help="разрешить импорт в непустой target "
                             "(осознанный повторный прогон)")
    args = parser.parse_args()
    if args.batch < 1:
        raise SystemExit("--batch должен быть >= 1")

    print(f"узлы: {store.NODES}")
    before = [node_count(i) for i in range(len(store.NODES))]
    print(f"до переноса сообщений по узлам: {before}")
    if any(before) and not args.allow_nonempty:
        raise SystemExit(
            f"target не пуст: сообщений по узлам {before}; миграция рассчитана "
            "на пустое хранилище, иначе id из Citus могут пересечься с "
            "выданными чатом. Для осознанного повторного импорта передайте "
            "--allow-nonempty."
        )

    conn = get_db_connection()
    cursor = conn.cursor()
    last_id = 0
    imported = 0
    verified = {i: set() for i in range(len(store.NODES))}
    sample = None  # (node_index, sender, recipient) для полной сверки диалога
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

            grouped = group_by_node(rows)
            batch_imported = 0
            for node_index in range(len(store.NODES)):
                payload = grouped[node_index]
                if not payload:
                    continue
                result = store.call_on_node(node_index, "dialog_import", (payload,))
                imported_on_node = int(result.get("imported", 0))
                assert imported_on_node == len(payload), \
                    f"узел {node_index}: импортировано {imported_on_node} из {len(payload)}"
                batch_imported += imported_on_node
                if sample is None:
                    first = payload[0]
                    sample = (node_index, first["sender"], first["recipient"])
                for row in payload:
                    assert node_has(node_index, row["id"]), \
                        f"id {row['id']} не найден на узле {node_index} после импорта"
                    verified[node_index].add(row["id"])

            imported += batch_imported
            last_id = rows[-1]["id"]
            counts = [node_count(i) for i in range(len(store.NODES))]
            for i in range(len(store.NODES)):
                assert counts[i] >= before[i], \
                    f"узел {i}: сообщений стало меньше ({before[i]} -> {counts[i]})"
                assert counts[i] >= len(verified[i]), \
                    f"узел {i}: {counts[i]} < проверенных id {len(verified[i])}"
            print(f"перенесено: {imported}, последний id: {last_id}, "
                  f"по узлам: {counts}")

        if imported == 0:
            print("нечего переносить")
            return

        if sample is not None:
            check_dialog(cursor, *sample, cutoff_id=last_id)

        after = [node_count(i) for i in range(len(store.NODES))]
        verified_total = sum(len(ids) for ids in verified.values())
        assert verified_total == imported, \
            f"проверено {verified_total} id из {imported}"
        for i in range(len(store.NODES)):
            assert after[i] >= before[i], \
                f"узел {i}: число сообщений уменьшилось ({before[i]} -> {after[i]})"
        print(f"PASS: импортировано {imported}, проверено {verified_total}, "
              f"по узлам было {before}, стало {after}")
    finally:
        cursor.close()
        put_db_connection(conn)


if __name__ == "__main__":
    main()
