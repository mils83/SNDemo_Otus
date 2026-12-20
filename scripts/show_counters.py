# -*- coding: utf-8 -*-
"""Показать счётчики пользователя: unread total, per-dialog, posts.

Запуск в контейнере app:
    docker compose exec app python scripts/show_counters.py --user-id 5

При недоступном counter — понятная ошибка и exit 1 (данные не выдумываем).
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import counter_client


def fetch(user_id: int) -> dict:
    """Прочитать unread total, per-dialog (prefix) и posts из counter."""
    total = counter_client.get_one("unread", f"{user_id}:total")
    posts = counter_client.get_one("posts", str(user_id))
    dialogs = [
        (item["key"], int(item.get("value") or 0))
        for item in counter_client.list_counters("unread", prefix=f"{user_id}:")
        if item["key"] != f"{user_id}:total"
    ]
    return {
        "total": int(total.get("value") or 0),
        "posts": int(posts.get("value") or 0),
        "dialogs": dialogs,
    }


def _print_table(rows: list[tuple], headers: tuple) -> None:
    """Простая ASCII-таблица без внешних зависимостей."""
    widths = [len(header) for header in headers]
    for row in rows:
        for index, cell in enumerate(row):
            widths[index] = max(widths[index], len(str(cell)))
    border = "+" + "+".join("-" * (width + 2) for width in widths) + "+"
    print(border)
    print("| " + " | ".join(
        str(header).ljust(widths[index])
        for index, header in enumerate(headers)) + " |")
    print(border)
    for row in rows:
        print("| " + " | ".join(
            str(cell).ljust(widths[index])
            for index, cell in enumerate(row)) + " |")
    print(border)


def print_counters(user_id: int, data: dict) -> None:
    """Таблица: total, каждый диалог и posts."""
    rows = [("unread total", data["total"])]
    rows.extend(
        (f"unread {key}", value) for key, value in data["dialogs"])
    rows.append(("posts", data["posts"]))
    print(f"Счётчики пользователя {user_id}:")
    _print_table(rows, ("counter", "value"))


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="Показать счётчики пользователя из counter-сервиса")
    parser.add_argument("--user-id", type=int, required=True)
    args = parser.parse_args(argv)
    try:
        data = fetch(args.user_id)
    except counter_client.CounterUnavailable as exc:
        print(f"counter недоступен: {exc}", file=sys.stderr)
        return 1
    except counter_client.CounterRejected as exc:
        print(f"counter отклонил запрос: {exc}", file=sys.stderr)
        return 1
    print_counters(args.user_id, data)
    return 0


if __name__ == "__main__":
    sys.exit(main())
