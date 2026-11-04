# -*- coding: utf-8 -*-
"""
Проверка потерь записей после failover (ДЗ №9 «Репликация»).

Читает CSV из scripts/write_load.py, берёт id подтверждённых записей
(непустой id = HTTP 201) и проверяет их наличие в write_test на мастере.
Записи, подтверждённые синхронным кворумом, обязаны пережить failover:
пропавший id = потерянная транзакция.

Пример запуска:
    python scripts/verify_loss.py --csv docs/reports/replication/write_fo.csv
"""
import argparse
import csv
import os

import psycopg2

BATCH = 5000


def load_ids(path: str) -> list:
    """id из CSV (непустой id = запись получила 201 от бекенда)."""
    ids = []
    with open(path, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            raw = (row.get("id") or "").strip()
            if raw:
                ids.append(int(raw))
    return ids


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", required=True)
    ap.add_argument("--dbport", default=os.getenv("DB_PORT", "5432"))
    args = ap.parse_args()

    ids = load_ids(args.csv)

    conn = psycopg2.connect(
        host=os.getenv("DB_HOST", "<REMOTE_HOST>"),
        port=args.dbport,
        dbname=os.getenv("DB_NAME", "social_network"),
        user=os.getenv("DB_USER", "postgres"),
        password=os.getenv("DB_PASSWORD", "postgres"),
    )
    try:
        cur = conn.cursor()
        cur.execute("SELECT count(*) FROM write_test")
        db_count = cur.fetchone()[0]
        # Наличие каждого id проверяем батчами по 5000.
        missing = []
        for i in range(0, len(ids), BATCH):
            batch = ids[i:i + BATCH]
            cur.execute("SELECT id FROM write_test WHERE id = ANY(%s)",
                        (batch,))
            found = {r[0] for r in cur.fetchall()}
            missing.extend(id_ for id_ in batch if id_ not in found)
        cur.close()
    finally:
        conn.close()

    print(f"confirmed_in_csv = {len(ids)}")
    print(f"db_count = {db_count}")
    print(f"missing = {len(missing)}")
    if missing:
        print(f"пропавшие id (первые 20): {missing[:20]}")
    else:
        print("lost = 0")


if __name__ == "__main__":
    main()
