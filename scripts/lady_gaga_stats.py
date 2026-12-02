"""Распределение сообщений «горячего» пользователя по шардам (JSON для отчёта).

Регистрирует одного отправителя и N получателей, шлёт по сообщению в каждый
диалог, затем для каждого dialog_id спрашивает у Citus номер шарда
(get_shard_id_for_distribution_column) и пишет JSON {"<shardid>": <count>}.
Это демонстрация «эффекта Леди Гаги»: ключ dialog_id разносит записи одного
отправителя по разным шардам.

Сообщения после замера удаляются. JSON используется как --lady-json в
scripts/plot_report.py.

Запуск (внутри app): python scripts/lady_gaga_stats.py \
    --messages 20 --out scripts/data/lady_gaga.json
"""
import argparse
import json
import os
from pathlib import Path
from uuid import uuid4

import httpx
import psycopg2
import psycopg2.extras

BASE_URL = os.getenv("BASE_URL", "http://localhost:8000")
PASSWORD = "testpass123"


def _register(client: httpx.Client) -> tuple[int, str]:
    username = f"ladygaga_{uuid4().hex}"
    r = client.post("/user/register", json={
        "username": username, "password": PASSWORD,
        "first_name": "Леди", "last_name": "Гага",
        "birth_date": "1990-01-01", "gender": "female",
    })
    r.raise_for_status()
    uid = r.json()["id"]
    r = client.post("/login", data={"username": username, "password": PASSWORD})
    r.raise_for_status()
    return uid, r.json()["access_token"]


def main():
    parser = argparse.ArgumentParser(description="Леди Гага: сообщения по шардам")
    parser.add_argument("--messages", type=int, default=20)
    parser.add_argument("--out", default="scripts/data/lady_gaga.json")
    parser.add_argument("--base-url", default=BASE_URL)
    args = parser.parse_args()

    marker = f"lady-gaga-{uuid4().hex[:8]}"
    with httpx.Client(base_url=args.base_url, timeout=30) as client:
        hot_id, token = _register(client)
        headers = {"Authorization": f"Bearer {token}"}
        recipients = [_register(client)[0] for _ in range(args.messages)]
        for i, rid in enumerate(recipients):
            r = client.post(f"/dialog/{rid}/send",
                            json={"text": f"{marker}-{i}"}, headers=headers)
            r.raise_for_status()

    conn = psycopg2.connect(
        host=os.getenv("DB_HOST", "localhost"),
        port=os.getenv("DB_PORT", "5432"),
        dbname=os.getenv("DB_NAME", "social_network"),
        user=os.getenv("DB_USER", "postgres"),
        password=os.getenv("DB_PASSWORD", "postgres"),
        cursor_factory=psycopg2.extras.RealDictCursor,
    )
    counts = {}
    try:
        with conn.cursor() as cur:
            for rid in recipients:
                did = f"{min(hot_id, rid)}:{max(hot_id, rid)}"
                cur.execute(
                    "SELECT get_shard_id_for_distribution_column('messages', %s) AS s",
                    (did,),
                )
                shard = str(cur.fetchone()["s"])
                counts[shard] = counts.get(shard, 0) + 1
            cur.execute(
                "DELETE FROM messages WHERE sender_id = %s AND text LIKE %s",
                (hot_id, f"{marker}-%"),
            )
        conn.commit()
    finally:
        conn.close()

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(counts, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"сообщений={args.messages} шардов={len(counts)} counts={counts} -> {out}")


if __name__ == "__main__":
    main()
