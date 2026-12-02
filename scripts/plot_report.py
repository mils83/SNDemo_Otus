"""Графики отчёта ДЗ «Диалоги» из фактических прогонов (matplotlib, Agg).

PNG:
- load_timeline.png — RPS (send+list) и p95 латентности по секундам,
  окно ребаланса заштриховано (--rebalance-start/--rebalance-end в ISO или
  --summary scripts/data/reshard_summary.json, откуда окно читается);
- shards_before_after.png — шардов и байт на воркер до/после решардинга
  (снимки cluster_stats.py);
- lady_gaga.png (при --lady-json) — сообщения горячего пользователя по шардам;
  JSON: объект {"<shardid>": <count>, ...} (scripts/lady_gaga_stats.py).

Запуск: python scripts/plot_report.py --load scripts/data/reshard_load.csv \
    --summary scripts/data/reshard_summary.json \
    --before scripts/data/stats_before.json --after scripts/data/stats_after.json \
    --lady-json scripts/data/lady_gaga.json --outdir scripts/data/img/
"""
import argparse
import csv
import json
from datetime import datetime
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402


def _read_load(path: str):
    with open(path, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    t0 = datetime.fromisoformat(rows[0]["ts"]) if rows else None
    xs = list(range(len(rows)))
    rps = [int(r["rps_send"]) + int(r["rps_list"]) for r in rows]
    p95 = [float(r["p95_ms"]) for r in rows]
    errors = [int(r["errors_send"]) + int(r["errors_list"]) for r in rows]
    return t0, xs, rps, p95, errors


def _per_node(snapshot: dict) -> dict:
    agg = {}
    for s in snapshot["shards"]:
        node = agg.setdefault(s["nodename"], {"shards": 0, "bytes": 0})
        node["shards"] += 1
        node["bytes"] += int(s.get("shard_size") or 0)
    return agg


def plot_timeline(load: str, outdir: Path, rb_start: str | None, rb_end: str | None):
    t0, xs, rps, p95, errors = _read_load(load)
    fig, ax1 = plt.subplots(figsize=(11, 4.5))
    ax1.plot(xs, rps, color="tab:blue", label="RPS (send+list)")
    ax1.set_xlabel("секунды от старта нагрузки")
    ax1.set_ylabel("RPS", color="tab:blue")
    ax2 = ax1.twinx()
    ax2.plot(xs, p95, color="tab:red", label="p95, мс")
    ax2.set_ylabel("p95 латентность, мс", color="tab:red")
    if rb_start and rb_end and t0:
        a = (datetime.fromisoformat(rb_start) - t0).total_seconds()
        b = (datetime.fromisoformat(rb_end) - t0).total_seconds()
        ax1.axvspan(max(0, a), min(len(xs) - 1, b), color="orange", alpha=0.25,
                    label="окно ребаланса")
    if any(errors):
        err_points = [(x, r) for x, r, e in zip(xs, rps, errors) if e]
        ax1.scatter([p[0] for p in err_points], [p[1] for p in err_points],
                    color="black", marker="x", label="ошибки")
    lines = ax1.get_lines() + ax2.get_lines()
    ax1.legend(lines, [l.get_label() for l in lines], loc="upper left")
    # list возвращает весь диалог, поэтому по мере роста переписки p95 растёт,
    # а RPS падает — это свойство данной нагрузки, а не эффект решардинга.
    ax1.set_title(
        "Нагрузка на диалоги во время решардинга\n"
        "дрейф RPS/p95 — рост диалога в list (свойство нагрузки), не решардинг",
        fontsize=10,
    )
    fig.tight_layout()
    fig.savefig(outdir / "load_timeline.png", dpi=130)
    plt.close(fig)


def plot_shards(before: str, after: str, outdir: Path):
    b, a = _per_node(json.loads(Path(before).read_text(encoding="utf-8"))), \
        _per_node(json.loads(Path(after).read_text(encoding="utf-8")))
    nodes = sorted(set(b) | set(a))
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4.2))
    width = 0.38
    xs = range(len(nodes))
    ax1.bar([x - width / 2 for x in xs], [b.get(n, {}).get("shards", 0) for n in nodes],
            width, label="до")
    ax1.bar([x + width / 2 for x in xs], [a.get(n, {}).get("shards", 0) for n in nodes],
            width, label="после")
    ax1.set_xticks(list(xs), nodes)
    ax1.set_ylabel("шардов messages")
    ax1.legend()
    ax1.set_title("Шарды на воркер")
    ax2.bar([x - width / 2 for x in xs], [b.get(n, {}).get("bytes", 0) / 1024 for n in nodes],
            width, label="до")
    ax2.bar([x + width / 2 for x in xs], [a.get(n, {}).get("bytes", 0) / 1024 for n in nodes],
            width, label="после")
    ax2.set_xticks(list(xs), nodes)
    ax2.set_ylabel("КБайт")
    ax2.legend()
    ax2.set_title("Размер шардов на воркер")
    fig.tight_layout()
    fig.savefig(outdir / "shards_before_after.png", dpi=130)
    plt.close(fig)


def plot_lady(lady_json: str, outdir: Path):
    data = json.loads(Path(lady_json).read_text(encoding="utf-8"))
    shards = sorted(data, key=lambda k: int(k))
    counts = [data[k] for k in shards]
    fig, ax = plt.subplots(figsize=(9, 4.2))
    ax.bar(shards, counts, color="tab:purple")
    ax.set_xlabel("shardid")
    ax.set_ylabel("сообщений горячего пользователя")
    ax.set_title("«Эффект Леди Гаги»: записи размазаны по шардам (ключ dialog_id)")
    fig.tight_layout()
    fig.savefig(outdir / "lady_gaga.png", dpi=130)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description="Графики отчёта ДЗ «Диалоги»")
    parser.add_argument("--load", required=True)
    parser.add_argument("--before", required=True)
    parser.add_argument("--after", required=True)
    parser.add_argument("--rebalance-start")
    parser.add_argument("--rebalance-end")
    parser.add_argument("--summary", help="reshard_summary.json: взять окно ребаланса оттуда")
    parser.add_argument("--lady-json")
    parser.add_argument("--outdir", required=True)
    args = parser.parse_args()

    rb_start, rb_end = args.rebalance_start, args.rebalance_end
    if args.summary:
        summary = json.loads(Path(args.summary).read_text(encoding="utf-8"))
        rb_start = rb_start or summary.get("rebalance_start")
        rb_end = rb_end or summary.get("rebalance_end")

    outdir = Path(args.outdir)
    outdir.mkdir(parents=True, exist_ok=True)
    plot_timeline(args.load, outdir, rb_start, rb_end)
    plot_shards(args.before, args.after, outdir)
    if args.lady_json:
        plot_lady(args.lady_json, outdir)
    print("saved:", ", ".join(sorted(p.name for p in outdir.glob("*.png"))))


if __name__ == "__main__":
    main()