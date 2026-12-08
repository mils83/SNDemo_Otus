# -*- coding: utf-8 -*-
"""Сквозная проверка модуля диалогов (Tarantool или SQL-бэкенд).

    docker compose exec app python scripts/verify_dialogs.py
    docker compose exec app python scripts/verify_dialogs.py --phase seed
    docker compose restart tarantool-1 tarantool-2
    docker compose exec app python scripts/verify_dialogs.py --phase check

`--expect-503` проверяет поведение при остановленном Tarantool.
"""
import argparse
import json
import os
import sys
import uuid

import httpx

BASE_URL = os.getenv("API_URL", "http://localhost:8000")
PASSWORD = "testpass123"
STATE = os.getenv("VERIFY_STATE", "scripts/data/verify_dialogs.json")
client = httpx.Client(base_url=BASE_URL, timeout=30)


def register(prefix: str) -> dict:
    username = f"{prefix}_{uuid.uuid4().hex[:8]}"
    r = client.post("/user/register", json={
        "username": username, "password": PASSWORD,
        "first_name": "Диалог", "last_name": "Тестов",
        "birth_date": "1990-01-01", "gender": "male",
    })
    assert r.status_code == 201, f"register: {r.status_code} {r.text}"
    return {"id": r.json()["id"], "username": username,
            "token": login(username)}


def login(username: str) -> str:
    r = client.post("/login", data={"username": username, "password": PASSWORD})
    assert r.status_code == 200, f"login: {r.status_code} {r.text}"
    return r.json()["access_token"]


def auth(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


def send(token: str, peer_id: int, text: str) -> httpx.Response:
    return client.post(f"/dialog/{peer_id}/send", json={"text": text},
                       headers=auth(token))


def listing(token: str, peer_id: int) -> httpx.Response:
    return client.get(f"/dialog/{peer_id}/list", headers=auth(token))


def scenario_full() -> None:
    a = register("vdiag_a")
    b = register("vdiag_b")
    c = register("vdiag_c")

    assert send(a["token"], b["id"], "первое").status_code == 200
    assert send(b["token"], a["id"], "второе").status_code == 200

    for who, peer in ((a, b), (b, a)):
        r = listing(who["token"], peer["id"])
        assert r.status_code == 200, r.text
        body = r.json()
        assert [m["text"] for m in body] == ["первое", "второе"], body
        assert body[0]["from"] == str(a["id"]) and body[0]["to"] == str(b["id"])
        assert body[1]["from"] == str(b["id"]) and body[1]["to"] == str(a["id"])

    r = listing(a["token"], c["id"])
    assert r.status_code == 200 and r.json() == [], "пустой диалог"

    assert send(a["token"], a["id"], "себе").status_code == 400, "self -> 400"
    assert send(a["token"], 99999999, "нет").status_code == 404, "нет получателя -> 404"
    assert send(a["token"], b["id"], "").status_code == 200, "пустой текст допустим"
    print("PASS scenario_full")


def scenario_503() -> None:
    a = register("vdiag_503")
    r = send(a["token"], 1, "x")
    assert r.status_code == 503, f"send без Tarantool: {r.status_code} {r.text}"
    r = listing(a["token"], 1)
    assert r.status_code == 503, f"list без Tarantool: {r.status_code} {r.text}"
    print("PASS scenario_503")


def scenario_seed() -> None:
    a = register("vdiag_wal_a")
    b = register("vdiag_wal_b")
    assert send(a["token"], b["id"], "wal-1").status_code == 200
    assert send(b["token"], a["id"], "wal-2").status_code == 200
    state = {
        "a": {"username": a["username"], "id": a["id"]},
        "b": {"username": b["username"], "id": b["id"]},
        "texts": ["wal-1", "wal-2"],
    }
    os.makedirs(os.path.dirname(STATE), exist_ok=True)
    with open(STATE, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False)
    print(f"PASS scenario_seed -> {STATE}")


def scenario_check() -> None:
    with open(STATE, encoding="utf-8") as f:
        state = json.load(f)
    a_token = login(state["a"]["username"])
    b_token = login(state["b"]["username"])
    r = listing(a_token, state["b"]["id"])
    assert r.status_code == 200, r.text
    assert [m["text"] for m in r.json()] == state["texts"], \
        f"после рестарта Tarantool: {r.json()}"
    r = listing(b_token, state["a"]["id"])
    assert [m["text"] for m in r.json()] == state["texts"]
    print("PASS scenario_check (WAL)")


def main() -> None:
    parser = argparse.ArgumentParser(description="Проверка диалогов")
    parser.add_argument("--phase", choices=["full", "seed", "check"], default="full")
    parser.add_argument("--expect-503", action="store_true")
    args = parser.parse_args()
    try:
        if args.phase == "seed":
            scenario_seed()
        elif args.phase == "check":
            scenario_check()
        elif args.expect_503:
            scenario_503()
        else:
            scenario_full()
    except Exception:
        import traceback
        traceback.print_exc()
        sys.exit(1)


if __name__ == "__main__":
    main()
