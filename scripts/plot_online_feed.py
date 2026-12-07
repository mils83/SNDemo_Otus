# -*- coding: utf-8 -*-
"""Графики для отчёта ДЗ «Онлайн-обновление ленты».

    python scripts/plot_online_feed.py \
        --lady-json-1 scripts/data/lady_gaga_1.json \
        --lady-json-4 scripts/data/lady_gaga_4.json \
        --ws-json-1 scripts/data/ws_1.json \
        --ws-json-3 scripts/data/ws_3.json \
        --outdir scripts/data/img/

Рисует доступные графики: время chunked fan-out при разном числе воркеров
и метрики доставки WS при разном числе инстансов. Запускается внутри
контейнера app; PNG потом переносятся в docs/reports/img/.
"""
import argparse
import json
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt


def plot_lady(path1: str, path4: str, outdir: str) -> None:
    with open(path1, encoding="utf-8") as f:
        r1 = json.load(f)
    with open(path4, encoding="utf-8") as f:
        r4 = json.load(f)
    labels = [f"{r1['worker_replicas']} воркер", f"{r4['worker_replicas']} воркера"]
    values = [r1["elapsed_seconds"], r4["elapsed_seconds"]]
    rates = [r1["posts_per_second"], r4["posts_per_second"]]

    fig, ax = plt.subplots(figsize=(7, 4.5))
    bars = ax.bar(labels, values, color=["#c0504d", "#4f81bd"])
    for bar, rate in zip(bars, rates):
        ax.annotate(f"{bar.get_height():.1f} c\n{rate:.0f} лент/с",
                    (bar.get_x() + bar.get_width() / 2, bar.get_height()),
                    ha="center", va="bottom")
    ax.set_ylabel("Время полного fan-out, c")
    ax.set_title(f"Fan-out селебрити: {r1['friends']} лент, порог чанкования превышен")
    ax.margins(y=0.25)
    fig.tight_layout()
    os.makedirs(outdir, exist_ok=True)
    out = os.path.join(outdir, "lady_gaga.png")
    fig.savefig(out, dpi=150)
    print(f"график: {out}")


def plot_ws(path1: str, path3: str, outdir: str) -> None:
    with open(path1, encoding="utf-8") as f:
        r1 = json.load(f)
    with open(path3, encoding="utf-8") as f:
        r3 = json.load(f)
    labels = [f"{r1['replicas']} инстанс", f"{r3['replicas']} инстанса"]
    connect = [r1["connect_seconds"], r3["connect_seconds"]]
    p95 = [r1["delivery_p95_ms"], r3["delivery_p95_ms"]]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10, 4.5))
    ax1.bar(labels, connect, color="#4f81bd")
    ax1.set_ylabel("Время установления соединений, c")
    ax1.set_title(f"Connect: {r1['clients']} клиентов")
    ax2.bar(labels, p95, color="#c0504d")
    ax2.set_ylabel("P95 доставки события, мс")
    ax2.set_title(f"Доставка: {r1['total_expected']} событий")
    for ax in (ax1, ax2):
        ax.margins(y=0.25)
    fig.tight_layout()
    os.makedirs(outdir, exist_ok=True)
    out = os.path.join(outdir, "ws_scaling.png")
    fig.savefig(out, dpi=150)
    print(f"график: {out}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Графики ДЗ «Онлайн-обновление ленты»")
    parser.add_argument("--lady-json-1")
    parser.add_argument("--lady-json-4")
    parser.add_argument("--ws-json-1")
    parser.add_argument("--ws-json-3")
    parser.add_argument("--outdir", default="scripts/data/img/")
    args = parser.parse_args()

    if args.lady_json_1 and args.lady_json_4:
        plot_lady(args.lady_json_1, args.lady_json_4, args.outdir)
    if args.ws_json_1 and args.ws_json_3:
        plot_ws(args.ws_json_1, args.ws_json_3, args.outdir)


if __name__ == "__main__":
    main()
