# -*- coding: utf-8 -*-
"""Графики «до/после» для ДЗ по In-Memory СУБД.

    docker compose exec app python scripts/plot_in_memory.py \
        --load-pg scripts/data/load_pg.csv --load-tt scripts/data/load_tt.csv \
        --read-pg scripts/data/read_pg.json --read-tt scripts/data/read_tt.json \
        --outdir scripts/data/img/
"""
import argparse
import csv
import json
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt


def read_load(path: str) -> dict:
    rps, p95 = [], []
    with open(path, encoding="utf-8") as f:
        for row in csv.DictReader(f):
            rps.append(int(row["rps_send"]) + int(row["rps_list"]))
            p95.append(float(row["p95_ms"]))
    return {"rps": rps, "p95": p95}


def plot_load(pg: str, tt: str, outdir: str) -> None:
    data = {"Citus (SQL)": read_load(pg), "Tarantool": read_load(tt)}
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4.5))
    for label, series in data.items():
        ax1.plot(series["rps"], label=label)
        ax2.plot(series["p95"], label=label)
    ax1.set_title("RPS (send+list) по секундам")
    ax1.set_xlabel("секунда")
    ax1.set_ylabel("RPS")
    ax2.set_title("p95 латентности, мс")
    ax2.set_xlabel("секунда")
    ax2.set_ylabel("мс")
    for ax in (ax1, ax2):
        ax.legend()
        ax.grid(alpha=0.3)
    fig.tight_layout()
    os.makedirs(outdir, exist_ok=True)
    out = os.path.join(outdir, "in_memory_load.png")
    fig.savefig(out, dpi=150)
    print(f"график: {out}")


def plot_read(pg: str, tt: str, outdir: str, pg_small: str = None, tt_small: str = None) -> None:
    with open(pg, encoding="utf-8") as f:
        r_pg = json.load(f)
    with open(tt, encoding="utf-8") as f:
        r_tt = json.load(f)

    labels = ["Citus (SQL)", "Tarantool"]
    if pg_small and tt_small:
        with open(pg_small, encoding="utf-8") as f:
            s_pg = json.load(f)
        with open(tt_small, encoding="utf-8") as f:
            s_tt = json.load(f)
        groups = [s_pg, r_pg]
        titles = [f"{s_pg['messages']} сообщений", f"{r_pg['messages']} сообщений"]
        x = [0, 1]
        width = 0.35
        fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4.5))
        for i, (group, title) in enumerate(zip([(s_pg, s_tt), (r_pg, r_tt)], titles)):
            ax1.bar([v + i * width for v in x], [group[0]["rps"], group[1]["rps"]],
                    width=width, label=title)
            ax2.bar([v + i * width for v in x], [group[0]["p95_ms"], group[1]["p95_ms"]],
                    width=width, label=title)
        for ax in (ax1, ax2):
            ax.set_xticks([v + width / 2 for v in x], labels)
            ax.legend()
            ax.margins(y=0.2)
    else:
        fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10, 4.5))
        ax1.bar(labels, [r_pg["rps"], r_tt["rps"]], color=["#4f81bd", "#c0504d"])
        ax2.bar(labels, [r_pg["p95_ms"], r_tt["p95_ms"]], color=["#4f81bd", "#c0504d"])
        for ax in (ax1, ax2):
            ax.margins(y=0.2)

    ax1.set_title("Read: RPS")
    ax1.set_ylabel("RPS")
    ax2.set_title("Read: p95, мс")
    ax2.set_ylabel("мс")
    fig.tight_layout()
    os.makedirs(outdir, exist_ok=True)
    out = os.path.join(outdir, "in_memory_read.png")
    fig.savefig(out, dpi=150)
    print(f"график: {out}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Графики In-Memory ДЗ")
    parser.add_argument("--load-pg")
    parser.add_argument("--load-tt")
    parser.add_argument("--read-pg")
    parser.add_argument("--read-tt")
    parser.add_argument("--read-pg-small")
    parser.add_argument("--read-tt-small")
    parser.add_argument("--outdir", default="scripts/data/img/")
    args = parser.parse_args()
    if args.load_pg and args.load_tt:
        plot_load(args.load_pg, args.load_tt, args.outdir)
    if args.read_pg and args.read_tt:
        plot_read(args.read_pg, args.read_tt, args.outdir,
                  args.read_pg_small, args.read_tt_small)


if __name__ == "__main__":
    main()
