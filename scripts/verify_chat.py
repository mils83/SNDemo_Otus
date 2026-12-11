# -*- coding: utf-8 -*-
"""Сквозная проверка чат-сервиса: v1, пагинация, совместимость (включая
длинный старый list), X-Request-Id и шардирование.

    docker compose exec app python scripts/verify_chat.py
    docker compose stop tarantool-1 tarantool-2
    docker compose exec app python scripts/verify_chat.py --expect-503
    docker compose start tarantool-1 tarantool-2

Запуск — в контейнере app: старый API доступен на localhost:8000 (env BASE_URL),
v1 — по CHAT_URL (по умолчанию http://chat:8000). Для прямых проверок узлов
(сценарий шардирования) адреса берутся из chat.store.NODES; в app нет
TARANTOOL_NODES, поэтому дефолт выставляется до импорта chat.store.

Вне Docker: CHAT_URL=http://localhost:8100 BASE_URL=http://localhost:8000
TARANTOOL_NODES=localhost:3301,localhost:3302.

Exit code 0 только если все сценарии PASS; --expect-503 проверяет только 503.
"""
import argparse
import os
import sys
import traceback
import uuid

# До импорта chat.store: контейнер app не получает TARANTOOL_NODES из compose.
os.environ.setdefault("TARANTOOL_NODES", "tarantool-1:3301,tarantool-2:3301")
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import httpx

import dialogs
from chat import store

OLD_BASE = os.getenv("BASE_URL", "http://localhost:8000").rstrip("/")
NEW_BASE = os.getenv("CHAT_URL", "http://chat:8000").rstrip("/")
PASSWORD = "testpass123"

old_api = httpx.Client(base_url=OLD_BASE, timeout=30)
new_api = httpx.Client(base_url=NEW_BASE, timeout=30)


# --- Общие помощники --------------------------------------------------------

def register(prefix: str) -> dict:
    """Зарегистрировать пользователя через монолит и получить токен."""
    username = f"{prefix}_{uuid.uuid4().hex[:8]}"
    r = old_api.post("/user/register", json={
        "username": username, "password": PASSWORD,
        "first_name": "Чат", "last_name": "Тестов",
        "birth_date": "1990-01-01", "gender": "male",
    })
    assert r.status_code == 201, f"register: {r.status_code} {r.text}"
    return {"id": r.json()["id"], "username": username, "token": login(username)}


def login(username: str) -> str:
    r = old_api.post("/login", data={"username": username, "password": PASSWORD})
    assert r.status_code == 200, f"login: {r.status_code} {r.text}"
    return r.json()["access_token"]


def auth(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


def v1_send(token: str, peer_id: int, text: str,
            request_id: str | None = None) -> httpx.Response:
    headers = auth(token)
    if request_id is not None:
        headers["X-Request-Id"] = request_id
    return new_api.post(f"/v1/dialogs/{peer_id}/messages",
                        json={"text": text}, headers=headers)


def v1_list(token: str, peer_id: int, request_id: str | None = None,
            **params) -> httpx.Response:
    headers = auth(token)
    if request_id is not None:
        headers["X-Request-Id"] = request_id
    return new_api.get(f"/v1/dialogs/{peer_id}/messages",
                       params=params or None, headers=headers)


def old_send(token: str, peer_id: int, text: str,
             request_id: str | None = None) -> httpx.Response:
    headers = auth(token)
    if request_id is not None:
        headers["X-Request-Id"] = request_id
    return old_api.post(f"/dialog/{peer_id}/send",
                        json={"text": text}, headers=headers)


def old_list(token: str, peer_id: int,
             request_id: str | None = None) -> httpx.Response:
    headers = auth(token)
    if request_id is not None:
        headers["X-Request-Id"] = request_id
    return old_api.get(f"/dialog/{peer_id}/list", headers=headers)


def _v1_page(response: httpx.Response) -> dict:
    """Разобрать страницу v1 и проверить форму конверта."""
    assert response.status_code == 200, f"v1 list: {response.status_code} {response.text}"
    body = response.json()
    assert set(body) == {"messages", "has_more"}, f"конверт v1: {body}"
    assert isinstance(body["messages"], list), body
    assert isinstance(body["has_more"], bool), body
    for message in body["messages"]:
        assert set(message) == {"id", "from", "to", "text", "created_at"}, message
        assert isinstance(message["id"], int) and message["id"] > 0, message
        assert isinstance(message["from"], str), message
        assert isinstance(message["to"], str), message
        assert isinstance(message["text"], str), message
        assert isinstance(message["created_at"], (int, float)), message
    return body


def node_count(node_index: int) -> int:
    """Число сообщений на конкретном узле Tarantool."""
    payload = store.call_on_node(node_index, "dialog_count", ())
    assert "count" in payload, f"dialog_count узла {node_index}: {payload}"
    return int(payload["count"])


# --- Сценарии ---------------------------------------------------------------

def scenario_v1() -> None:
    """Контракт v1: успешная отправка, ошибки 400/401/404, пустой текст."""
    a = register("vchat_a")
    b = register("vchat_b")
    c = register("vchat_empty")

    r = v1_send(a["token"], b["id"], "первое")
    assert r.status_code == 201, f"v1 send: {r.status_code} {r.text}"
    sent = r.json()
    assert set(sent) == {"id", "created_at"}, f"ответ send: {sent}"
    assert isinstance(sent["id"], int) and sent["id"] > 0, sent
    assert isinstance(sent["created_at"], (int, float)), sent

    assert v1_send(a["token"], a["id"], "себе").status_code == 400, "self -> 400"
    assert v1_send(a["token"], 99999999, "нет").status_code == 404, \
        "несуществующий получатель -> 404"
    assert v1_list(a["token"], 99999999).status_code == 404, \
        "list несуществующего получателя -> 404"

    r = new_api.post(f"/v1/dialogs/{b['id']}/messages", json={"text": "x"})
    assert r.status_code == 401, f"send без токена: {r.status_code} {r.text}"
    r = new_api.get(f"/v1/dialogs/{b['id']}/messages")
    assert r.status_code == 401, f"list без токена: {r.status_code} {r.text}"
    broken = {"Authorization": "Bearer broken.token.value"}
    r = new_api.post(f"/v1/dialogs/{b['id']}/messages",
                     json={"text": "x"}, headers=broken)
    assert r.status_code == 401, f"send с битым токеном: {r.status_code} {r.text}"
    r = new_api.get(f"/v1/dialogs/{b['id']}/messages", headers=broken)
    assert r.status_code == 401, f"list с битым токеном: {r.status_code} {r.text}"

    # Пустой текст — допустимое сообщение (как и в старом API).
    assert v1_send(a["token"], b["id"], "").status_code == 201, \
        "пустой текст -> 201"

    body = _v1_page(v1_list(a["token"], b["id"]))
    assert body["has_more"] is False, body
    assert [m["text"] for m in body["messages"]] == ["", "первое"], body
    assert body["messages"][0]["from"] == str(a["id"]), body
    assert body["messages"][0]["to"] == str(b["id"]), body

    empty = _v1_page(v1_list(a["token"], c["id"]))
    assert empty == {"messages": [], "has_more": False}, f"пустой диалог: {empty}"
    print("PASS scenario_v1")


def scenario_pagination() -> None:
    """25 сообщений, limit=10: три страницы без потерь/дублей, newest-first."""
    a = register("vchat_page_a")
    b = register("vchat_page_b")
    texts = [f"page-{i:02d}" for i in range(1, 26)]
    sent_ids = []
    for text in texts:
        r = v1_send(a["token"], b["id"], text)
        assert r.status_code == 201, f"send {text}: {r.status_code} {r.text}"
        sent_ids.append(r.json()["id"])

    page1 = _v1_page(v1_list(a["token"], b["id"], limit=10))
    assert len(page1["messages"]) == 10 and page1["has_more"] is True, page1
    page2 = _v1_page(v1_list(
        a["token"], b["id"], limit=10, before_id=page1["messages"][-1]["id"]))
    assert len(page2["messages"]) == 10 and page2["has_more"] is True, page2
    page3 = _v1_page(v1_list(
        a["token"], b["id"], limit=10, before_id=page2["messages"][-1]["id"]))
    assert len(page3["messages"]) == 5 and page3["has_more"] is False, page3

    pages = page1["messages"] + page2["messages"] + page3["messages"]
    ids = [m["id"] for m in pages]
    assert len(ids) == len(set(ids)) == 25, f"дубли/потери: {ids}"
    assert ids == sorted(sent_ids, reverse=True), \
        "страницы не newest-first или перепутан порядок"
    assert [m["text"] for m in pages] == list(reversed(texts)), \
        "тексты страниц не совпали с отправленными"

    # before_id самого старого сообщения — пустая страница.
    tail = _v1_page(v1_list(a["token"], b["id"], limit=10, before_id=ids[-1]))
    assert tail == {"messages": [], "has_more": False}, f"хвост: {tail}"

    # Граница limit == остаток: has_more не должен врать ни в одну сторону.
    exact = _v1_page(v1_list(a["token"], b["id"], limit=25))
    assert len(exact["messages"]) == 25 and exact["has_more"] is False, exact
    almost = _v1_page(v1_list(a["token"], b["id"], limit=24))
    assert len(almost["messages"]) == 24 and almost["has_more"] is True, almost

    # Контрактные границы query-параметров v1.
    one = _v1_page(v1_list(a["token"], b["id"], limit=1))
    assert len(one["messages"]) == 1 and one["has_more"] is True, one
    max_page = _v1_page(v1_list(a["token"], b["id"], limit=200))
    assert len(max_page["messages"]) == 25 and max_page["has_more"] is False, max_page
    assert v1_list(a["token"], b["id"], limit=201).status_code == 422, \
        "limit=201 должен отклоняться (422)"
    assert v1_list(a["token"], b["id"], before_id=0).status_code == 422, \
        "before_id=0 должен отклоняться (422)"
    print("PASS scenario_pagination")


def scenario_compatibility() -> None:
    """Сообщения ходят между старым API и v1; старый list полный и хронологичный."""
    a = register("vchat_old_a")
    b = register("vchat_old_b")

    r = old_send(a["token"], b["id"], "старый-1")
    assert r.status_code == 200, f"old send: {r.status_code} {r.text}"
    assert r.json() == {"message": "Сообщение отправлено"}, r.json()

    body = _v1_page(v1_list(a["token"], b["id"]))
    assert [m["text"] for m in body["messages"]] == ["старый-1"], body
    assert body["messages"][0]["from"] == str(a["id"]), body
    assert body["messages"][0]["to"] == str(b["id"]), body

    r = v1_send(b["token"], a["id"], "новый-1")
    assert r.status_code == 201, f"v1 send: {r.status_code} {r.text}"

    r = old_list(a["token"], b["id"])
    assert r.status_code == 200, f"old list: {r.status_code} {r.text}"
    data = r.json()
    assert isinstance(data, list), f"старый list не массив: {data}"
    assert [m["text"] for m in data] == ["старый-1", "новый-1"], data
    assert all(set(m) == {"from", "to", "text"} for m in data), \
        f"лишние поля в старом list: {data}"
    assert data[0]["from"] == str(a["id"]) and data[0]["to"] == str(b["id"]), data
    assert data[1]["from"] == str(b["id"]) and data[1]["to"] == str(a["id"]), data

    # Диалог симметричен: со стороны B старая выдача та же и в том же порядке.
    r = old_list(b["token"], a["id"])
    assert r.status_code == 200, r.text
    assert [m["text"] for m in r.json()] == ["старый-1", "новый-1"], r.json()
    print("PASS scenario_compatibility")


def scenario_long_list() -> None:
    """Старый list на длинном диалоге: 250 сообщений без потерь и дублей."""
    a = register("vchat_long_a")
    b = register("vchat_long_b")
    texts = [f"long-{i:03d}" for i in range(1, 251)]
    for text in texts:
        r = v1_send(a["token"], b["id"], text)
        assert r.status_code == 201, f"send {text}: {r.status_code} {r.text}"

    # Старый клиент не знает про страницы: фасад сам собирает 200 + 50.
    r = old_list(a["token"], b["id"])
    assert r.status_code == 200, f"old list: {r.status_code} {r.text}"
    data = r.json()
    assert isinstance(data, list), f"старый list не массив: {data}"
    assert len(data) == 250, f"старый list потерял сообщения: {len(data)}"
    assert all(set(m) == {"from", "to", "text"} for m in data), \
        f"лишние поля в старом list: {data[:1]}"
    assert [m["text"] for m in data] == texts, \
        "старый list не хронологичен или потерял сообщения"
    assert len({m["text"] for m in data}) == 250, "в старом list есть дубли"
    assert all(m["from"] == str(a["id"]) and m["to"] == str(b["id"])
               for m in data), "неверные from/to в старом list"
    print("PASS scenario_long_list: 250 сообщений")


def scenario_request_id() -> None:
    """Присланный X-Request-Id возвращается в ответах v1 и старого API."""
    a = register("vchat_rid_a")
    b = register("vchat_rid_b")
    suffix = uuid.uuid4().hex[:8]

    rid = f"verify-v1-send-{suffix}"
    r = v1_send(a["token"], b["id"], "rid-1", request_id=rid)
    assert r.status_code == 201, r.text
    assert r.headers.get("X-Request-Id") == rid, \
        f"v1 send: {r.headers.get('X-Request-Id')!r} != {rid!r}"

    rid = f"verify-v1-list-{suffix}"
    r = v1_list(a["token"], b["id"], request_id=rid)
    assert r.status_code == 200, r.text
    assert r.headers.get("X-Request-Id") == rid, \
        f"v1 list: {r.headers.get('X-Request-Id')!r} != {rid!r}"

    rid = f"verify-old-send-{suffix}"
    r = old_send(a["token"], b["id"], "rid-2", request_id=rid)
    assert r.status_code == 200, r.text
    assert r.headers.get("X-Request-Id") == rid, \
        f"old send: {r.headers.get('X-Request-Id')!r} != {rid!r}"

    rid = f"verify-old-list-{suffix}"
    r = old_list(a["token"], b["id"], request_id=rid)
    assert r.status_code == 200, r.text
    assert r.headers.get("X-Request-Id") == rid, \
        f"old list: {r.headers.get('X-Request-Id')!r} != {rid!r}"

    # Без входящего заголовка middleware генерирует непустой id.
    r = v1_list(a["token"], b["id"])
    assert r.headers.get("X-Request-Id"), "v1 не сгенерировал X-Request-Id"
    r = old_list(a["token"], b["id"])
    assert r.headers.get("X-Request-Id"), "старый API не сгенерировал X-Request-Id"
    print("PASS scenario_request_id")


def scenario_sharding() -> None:
    """≥10 диалогов: каждое сообщение попадает ровно на ожидаемый узел."""
    nodes = len(store.NODES)
    assert nodes >= 2, f"для шардирования нужно ≥2 узла, есть {store.NODES}"

    hub = register("vchat_shard_hub")
    dialogs_to_send = []
    used = set()
    attempt = 0
    # Набираем минимум 10 диалогов и гарантируем непустоту всех узлов.
    while len(dialogs_to_send) < 10 or len(used) < nodes:
        attempt += 1
        assert attempt <= 60, f"не удалось занять все узлы: {used} из {nodes}"
        peer = register(f"vchat_shard_p{attempt}")
        key = dialogs.dialog_id(hub["id"], peer["id"])
        node = store.shard_index(key)
        dialogs_to_send.append((peer, key, node))
        used.add(node)

    counts = [node_count(i) for i in range(nodes)]
    started = list(counts)
    increments = [0] * nodes
    for number, (peer, key, expected) in enumerate(dialogs_to_send, 1):
        r = v1_send(hub["token"], peer["id"], f"shard-{number}")
        assert r.status_code == 201, f"send {key}: {r.status_code} {r.text}"
        after = [node_count(i) for i in range(nodes)]
        for i in range(nodes):
            delta = after[i] - counts[i]
            assert delta == (1 if i == expected else 0), \
                f"диалог {key}: узел {i} изменился на {delta}, ожидался " \
                f"{'1' if i == expected else '0'} (было {counts}, стало {after})"
        counts = after
        increments[expected] += 1

    # Ответ в обратную сторону должен остаться на том же узле.
    peer, key, expected = dialogs_to_send[0]
    r = v1_send(peer["token"], hub["id"], "shard-reply")
    assert r.status_code == 201, f"reply {key}: {r.status_code} {r.text}"
    after = [node_count(i) for i in range(nodes)]
    for i in range(nodes):
        delta = after[i] - counts[i]
        assert delta == (1 if i == expected else 0), \
            f"ответ в {key}: узел {i} изменился на {delta}"
    counts = after
    increments[expected] += 1

    assert len(dialogs_to_send) >= 10, len(dialogs_to_send)
    assert set(range(nodes)) == used, f"не все узлы задействованы: {used}"
    assert all(value > 0 for value in increments), increments
    assert all(value > 0 for value in counts), counts
    assert counts != started, "счётчики узлов не изменились"
    print(f"PASS scenario_sharding: диалогов {len(dialogs_to_send)}, "
          f"узлы {store.NODES}, сообщений по узлам {counts}")


def scenario_503() -> None:
    """Остановленные узлы Tarantool: v1 и старый API отдают 503."""
    a = register("vchat_503_a")
    b = register("vchat_503_b")

    r = v1_send(a["token"], b["id"], "x")
    assert r.status_code == 503, f"v1 send без Tarantool: {r.status_code} {r.text}"
    r = v1_list(a["token"], b["id"])
    assert r.status_code == 503, f"v1 list без Tarantool: {r.status_code} {r.text}"
    r = old_send(a["token"], b["id"], "x")
    assert r.status_code == 503, f"old send без Tarantool: {r.status_code} {r.text}"
    r = old_list(a["token"], b["id"])
    assert r.status_code == 503, f"old list без Tarantool: {r.status_code} {r.text}"
    print("PASS scenario_503")


def main() -> None:
    parser = argparse.ArgumentParser(description="Сквозная проверка чат-сервиса")
    parser.add_argument("--expect-503", action="store_true",
                        help="проверить 503 при остановленных узлах Tarantool")
    args = parser.parse_args()
    try:
        if args.expect_503:
            scenario_503()
        else:
            scenario_v1()
            scenario_pagination()
            scenario_compatibility()
            scenario_long_list()
            scenario_request_id()
            scenario_sharding()
    except Exception:
        traceback.print_exc()
        sys.exit(1)


if __name__ == "__main__":
    main()
