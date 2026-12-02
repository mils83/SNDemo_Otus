"""Снимки состояния Citus-кластера для таблиц отчёта ДЗ «Диалоги».

Ходит в координатор (env как в database.py) и снимает встроенные вьюхи:
pg_dist_node (узлы), citus_shards (размещение и размеры шардов messages),
citus_rebalance_progress() (прогресс переноса, [] если ребаланса нет).
Снимки «до / во время / после» решардинга дают таблицы отчёта.

Запуск: python scripts/cluster_stats.py --label before --out scripts/data/stats_before.json
"""
import argparse
import json
import os
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import psycopg2
import psycopg2.extras


def connect():
    return psycopg2.connect(
        host=os.getenv("DB_HOST", "localhost"),
        port=os.getenv("DB_PORT", "5432"),
        dbname=os.getenv("DB_NAME", "social_network"),
        user=os.getenv("DB_USER", "postgres"),
        password=os.getenv("DB_PASSWORD", "postgres"),
        cursor_factory=psycopg2.extras.RealDictCursor,
    )


def snapshot(conn) -> dict:
    with conn.cursor() as cur:
        cur.execute("SELECT nodename, nodeport, isactive FROM pg_dist_node ORDER BY nodename")
        nodes = cur.fetchall()
        cur.execute(
            "SELECT shardid, nodename, shard_size FROM citus_shards "
            "WHERE table_name = 'messages'::regclass ORDER BY shardid"
        )
        shards = cur.fetchall()
        # citus_rebalance_progress() появляется только на время ребаланса.
        cur.execute("SELECT to_regprocedure('citus_rebalance_progress()') AS f")
        if cur.fetchone()["f"] is not None:
            cur.execute("SELECT * FROM citus_rebalance_progress()")
            rebalance = cur.fetchall()
        else:
            rebalance = []
    return {"nodes": nodes, "shards": shards, "rebalance": rebalance}


def main():
    parser = argparse.ArgumentParser(description="Снимок состояния Citus-кластера")
    parser.add_argument("--label", required=True, help="метка снимка (before/after/...)")
    parser.add_argument("--out", required=True, help="куда сохранить JSON")
    args = parser.parse_args()

    conn = connect()
    try:
        data = snapshot(conn)
    finally:
        conn.close()

    data = {
        "label": args.label,
        "ts": datetime.now(timezone.utc).isoformat(),
        **data,
    }
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(data, ensure_ascii=False, indent=2, default=str), encoding="utf-8")

    per_node = Counter(s["nodename"] for s in data["shards"])
    print(f"label={args.label} nodes={[n['nodename'] for n in data['nodes']]}")
    print(f"shards={len(data['shards'])} per_node={dict(per_node)} rebalance_rows={len(data['rebalance'])}")
    print(f"saved: {out}")


if __name__ == "__main__":
    main()