"""Демо решардинга Citus без даунтайма под непрерывной нагрузкой.

Сценарий (критерий зачёта ДЗ): снимок before -> регистрация worker3 (если нет)
-> старт нагрузки (dialog_load.run_load в потоке) -> citus_rebalance_start()
-> poll pg_dist_background_job.state до терминального статуса -> снимок after
-> ассерты:
  * ноль ошибок send/list за всё окно нагрузки;
  * count(messages) after >= before + отправленные (данные не терялись);
  * шарды распределены по всем активным воркерам, макс-мин размещения <= 1;
  * max(id) растёт после переноса шардов (записи в новые размещения проходят).

Пишет summary JSON (окна ребаланса ISO, counts, размещение, ошибки) и снимки
before/after для plot_report.py. worker3 должен быть поднят compose-профилем
scale ДО запуска скрипта.

Запуск: python scripts/reshard_demo.py --seconds 120 --out scripts/data/reshard_summary.json
"""
import argparse
import json
import os
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import psycopg2
import psycopg2.extras

import cluster_stats
import dialog_load


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _placement(snapshot: dict) -> dict:
    per = {}
    for s in snapshot["shards"]:
        per[s["nodename"]] = per.get(s["nodename"], 0) + 1
    return per


def _save_snapshot(conn, label: str, path: str):
    data = {"label": label, "ts": _now(), **cluster_stats.snapshot(conn)}
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(data, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    return data


def main():
    parser = argparse.ArgumentParser(description="Решардинг Citus под нагрузкой")
    parser.add_argument("--seconds", type=int, default=120)
    parser.add_argument("--pairs", type=int, default=4)
    parser.add_argument("--out", default="scripts/data/reshard_summary.json")
    parser.add_argument("--load-csv", default="scripts/data/reshard_load.csv")
    parser.add_argument("--before", default="scripts/data/stats_before.json")
    parser.add_argument("--after", default="scripts/data/stats_after.json")
    args = parser.parse_args()

    conn = psycopg2.connect(
        host=os.getenv("DB_HOST", "localhost"),
        port=os.getenv("DB_PORT", "5432"),
        dbname=os.getenv("DB_NAME", "social_network"),
        user=os.getenv("DB_USER", "postgres"),
        password=os.getenv("DB_PASSWORD", "postgres"),
        cursor_factory=psycopg2.extras.RealDictCursor,
    )
    conn.autocommit = True
    cur = conn.cursor()

    before = _save_snapshot(conn, "before", args.before)
    cur.execute("SELECT count(*) AS c, coalesce(max(id), 0) AS m FROM messages")
    row = cur.fetchone()
    count_before, maxid_before = row["c"], row["m"]

    cur.execute("SELECT 1 FROM pg_dist_node WHERE nodename = 'worker3'")
    if not cur.fetchone():
        try:
            cur.execute("SELECT citus_add_node('worker3', 5432)")
        except psycopg2.OperationalError as exc:
            raise SystemExit(
                "FAIL: worker3 недоступен — поднимите стенд с --profile scale "
                f"({exc})"
            ) from exc
        print("worker3 registered")

    result = {
        "total_send": 0,
        "total_list": 0,
        "errors_send": 0,
        "errors_list": 0,
    }
    load_error = {}

    def run_load_thread():
        try:
            result.update(dialog_load.run_load(args.seconds, args.pairs, args.load_csv))
        except Exception as exc:  # noqa: BLE001 — сообщим понятной ошибкой ниже
            load_error["error"] = repr(exc)

    load = threading.Thread(target=run_load_thread, daemon=True)
    load.start()
    time.sleep(5)  # нагрузка разогналась до старта ребаланса

    rb_start = _now()
    cur.execute("SELECT citus_rebalance_start() AS job_id")
    job_id = cur.fetchone()["job_id"]
    if job_id is None:
        raise SystemExit("FAIL: citus_rebalance_start() вернул NULL — нечего ребалансить")
    print("rebalance started:", rb_start, "job:", job_id)
    # citus_rebalance_start асинхронный: ждём терминального статуса job'а
    # (pg_dist_background_job), а не появления/исчезновения progress-функции.
    deadline = time.time() + 600
    status = None
    while time.time() < deadline:
        cur.execute("SELECT state FROM pg_dist_background_job WHERE job_id = %s", (job_id,))
        row = cur.fetchone()
        status = row["state"] if row else None
        if status in ("finished", "done", "failed", "cancelled"):
            break
        time.sleep(2)
    else:
        raise SystemExit("FAIL: rebalance не завершился за 10 минут")
    if status not in ("finished", "done"):
        raise SystemExit(f"FAIL: rebalance job state={status}")
    rb_end = _now()
    # Снимок max(id) сразу после ребаланса: он должен вырасти до конца нагрузки,
    # иначе проверка «sequence продолжает расти» была бы вакуумной (до/после
    # старта нагрузки id растёт при любом успешном send).
    cur.execute("SELECT coalesce(max(id), 0) AS m FROM messages")
    maxid_at_rebalance_end = cur.fetchone()["m"]
    print("rebalance finished:", rb_end, "max_id:", maxid_at_rebalance_end)

    load.join(timeout=args.seconds + 60)
    if load.is_alive():
        raise SystemExit("FAIL: поток нагрузки не завершился после остановки")
    if load_error:
        raise SystemExit(f"FAIL: нагрузка упала: {load_error['error']}")
    after = _save_snapshot(conn, "after", args.after)
    cur.execute("SELECT count(*) AS c, coalesce(max(id), 0) AS m FROM messages")
    row = cur.fetchone()
    count_after, maxid_after = row["c"], row["m"]
    cur.execute(
        "SELECT nodename FROM pg_dist_node "
        "WHERE isactive AND noderole = 'primary' AND shouldhaveshards "
        "ORDER BY nodename"
    )
    active_workers = [r["nodename"] for r in cur.fetchall()]
    conn.close()

    errors = result["errors_send"] + result["errors_list"]
    placement_before, placement_after = _placement(before), _placement(after)
    checks = {
        "zero_errors_under_load": errors == 0,
        "no_data_loss": count_after >= count_before + result["total_send"],
        "shards_on_all_active_workers": (
            bool(placement_after) and set(placement_after) == set(active_workers)
        ),
        "balanced_placement": (
            bool(placement_after)
            and max(placement_after.values()) - min(placement_after.values()) <= 1
        ),
        "sequence_continues": maxid_after > maxid_at_rebalance_end,
    }
    summary = {
        "rebalance_start": rb_start,
        "rebalance_end": rb_end,
        "count_before": count_before,
        "count_after": count_after,
        "total_send": result["total_send"],
        "total_list": result["total_list"],
        "errors_send": result["errors_send"],
        "errors_list": result["errors_list"],
        "max_id_before": maxid_before,
        "max_id_at_rebalance_end": maxid_at_rebalance_end,
        "max_id_after": maxid_after,
        "active_nodes": len(active_workers),
        "active_workers": active_workers,
        "placement_before": placement_before,
        "placement_after": placement_after,
        "load_csv": args.load_csv,
        "checks": checks,
    }
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    for name, ok in checks.items():
        print(f"{'PASS' if ok else 'FAIL'}: {name}")
    print(f"placement: {placement_before} -> {placement_after}; saved: {out}")
    raise SystemExit(0 if all(checks.values()) else 1)


if __name__ == "__main__":
    main()