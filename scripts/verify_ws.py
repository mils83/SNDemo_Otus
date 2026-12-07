# -*- coding: utf-8 -*-
"""Сквозная верификация ДЗ «Онлайн-обновление ленты» (WebSocket + RabbitMQ).

Запуск внутри контейнера приложения:
    docker compose exec app python scripts/verify_ws.py

Сценарии:
- targeted_delivery: пост друга приходит по WS только друзьям автора,
  посторонний пользователь D ничего не получает;
- multi_tab: две вкладки одного пользователя — обе получают событие
  (очередь на каждое соединение);
- offline_reconnect: пользователь offline в момент поста — событие не
  «копится», после реконнекта ничего не приходит, лента догоняется через REST;
- invalid_token: битый токен — handshake отклоняется;
- fallback (--expect-fallback, брокер остановлен): пост создаётся (200),
  лента материализуется синхронным fan-out, WS-сценарии пропускаются.

PASS/FAIL по каждому сценарию, exit 1 при любом FAIL.
"""
import argparse
import asyncio
import json
import os
import sys
import uuid

import httpx
from websockets.asyncio.client import connect

BASE_URL = os.getenv("API_URL", "http://localhost:8000")
WS_URL = os.getenv("WS_URL", "ws://ws:8000/post/feed/posted")
PASSWORD = "testpass123"
EVENT_TIMEOUT = float(os.getenv("EVENT_TIMEOUT", "15"))  # ожидание события
SILENCE_TIMEOUT = 2.0  # ожидание «ничего не пришло»
FEED_TIMEOUT = float(os.getenv("FEED_TIMEOUT", "15"))  # ожидание материализации ленты

client = httpx.Client(base_url=BASE_URL, timeout=30)


def register(suffix: str) -> tuple:
    username = f"onlinetest_{suffix}"
    r = client.post("/user/register", json={
        "username": username, "password": PASSWORD,
        "first_name": "Тест", "last_name": "Тестов",
        "birth_date": "1990-01-01", "gender": "male",
        "interests": "тесты", "city": "Москва",
    })
    assert r.status_code == 201, f"register: {r.status_code} {r.text}"
    user_id = r.json()["id"]
    r = client.post("/login", data={"username": username, "password": PASSWORD})
    assert r.status_code == 200, f"login: {r.status_code} {r.text}"
    return user_id, r.json()["access_token"]


def auth(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


def make_post(token: str, text: str) -> str:
    r = client.post("/post/create", json={"text": text}, headers=auth(token))
    assert r.status_code == 200, f"create: {r.status_code} {r.text}"
    return r.json()


def feed_has_post(token: str, post_id: str) -> bool:
    r = client.get("/post/feed?limit=100", headers=auth(token))
    assert r.status_code == 200, f"feed: {r.status_code} {r.text}"
    return any(p["id"] == post_id for p in r.json())


async def wait_feed(token: str, post_id: str, timeout: float) -> bool:
    """Отложенная материализация: пост должен появиться в ленте за timeout."""
    deadline = asyncio.get_event_loop().time() + timeout
    while asyncio.get_event_loop().time() < deadline:
        if feed_has_post(token, post_id):
            return True
        await asyncio.sleep(0.3)
    return False


async def open_ws(token: str, url: str = None):
    ws = await connect(url or WS_URL, additional_headers={"Authorization": f"Bearer {token}"})
    instance = ws.response.headers.get("x-ws-instance", "?") if getattr(ws, "response", None) else "?"
    return ws, instance


async def recv_timeout(ws, timeout: float) -> str | None:
    """Сообщение или None при тишине."""
    try:
        return await asyncio.wait_for(ws.recv(), timeout=timeout)
    except (asyncio.TimeoutError, TimeoutError):
        return None


# --- Сценарии ---------------------------------------------------------------

async def scenario_targeted_delivery() -> None:
    s = uuid.uuid4().hex[:8]
    a_id, a_tok = register(f"a_{s}")
    b_id, b_tok = register(f"b_{s}")
    c_id, c_tok = register(f"c_{s}")
    d_id, d_tok = register(f"d_{s}")
    assert client.put(f"/friend/add/{b_id}", headers=auth(a_tok)).status_code == 200
    assert client.put(f"/friend/add/{c_id}", headers=auth(a_tok)).status_code == 200

    async with connect(WS_URL, additional_headers={"Authorization": f"Bearer {b_tok}"}) as ws_b, \
               connect(WS_URL, additional_headers={"Authorization": f"Bearer {c_tok}"}) as ws_c, \
               connect(WS_URL, additional_headers={"Authorization": f"Bearer {d_tok}"}) as ws_d:
        post_id = make_post(a_tok, "событие в ленту")
        text_b = await asyncio.wait_for(ws_b.recv(), timeout=EVENT_TIMEOUT)
        text_c = await asyncio.wait_for(ws_c.recv(), timeout=EVENT_TIMEOUT)
        payload = httpx_get_json(text_b)
        assert payload["postId"] == post_id, f"postId: {payload}"
        assert payload["postText"] == "событие в ленту", f"postText: {payload}"
        assert payload["author_user_id"] == str(a_id), f"author_user_id: {payload}"
        payload_c = httpx_get_json(text_c)
        assert payload_c["postId"] == post_id, "C тоже получает событие"
        silence = await recv_timeout(ws_d, SILENCE_TIMEOUT)
        assert silence is None, f"посторонний D не должен получать события: {silence}"

    assert await wait_feed(b_tok, post_id, FEED_TIMEOUT), "лента B не материализована"
    assert await wait_feed(c_tok, post_id, FEED_TIMEOUT), "лента C не материализована"
    # D не друг автора — поста в его ленте нет и не будет.
    await asyncio.sleep(1.0)
    assert not feed_has_post(d_tok, post_id), "пост друга оказался в ленте постороннего D"


async def scenario_multi_tab() -> None:
    s = uuid.uuid4().hex[:8]
    a_id, a_tok = register(f"a_{s}")
    b_id, b_tok = register(f"b_{s}")
    assert client.put(f"/friend/add/{b_id}", headers=auth(a_tok)).status_code == 200

    ws1, inst1 = await open_ws(b_tok)
    ws2, inst2 = await open_ws(b_tok)
    try:
        post_id = make_post(a_tok, "две вкладки")
        m1 = await asyncio.wait_for(ws1.recv(), timeout=EVENT_TIMEOUT)
        m2 = await asyncio.wait_for(ws2.recv(), timeout=EVENT_TIMEOUT)
        assert httpx_get_json(m1)["postId"] == post_id
        assert httpx_get_json(m2)["postId"] == post_id
        # Инстансы могут совпасть на одном ws-инстансе: критично, что обе
        # очереди получили своё сообщение (разные вкладки на одном инстансе —
        # тоже случай per-connection очередей).
        print(f"    вкладки на инстансах: {inst1} / {inst2}")
    finally:
        await ws1.close()
        await ws2.close()


async def scenario_offline_reconnect() -> None:
    s = uuid.uuid4().hex[:8]
    a_id, a_tok = register(f"a_{s}")
    b_id, b_tok = register(f"b_{s}")
    assert client.put(f"/friend/add/{b_id}", headers=auth(a_tok)).status_code == 200

    # Отключаемся до поста: очередь исчезает, «offline» для брокера.
    ws1, _ = await open_ws(b_tok)
    await ws1.close()
    await asyncio.sleep(0.5)

    post_id = make_post(a_tok, "пост в офлайн")
    await asyncio.sleep(1.0)

    ws2, _ = await open_ws(b_tok)
    try:
        silence = await recv_timeout(ws2, SILENCE_TIMEOUT)
        assert silence is None, f"событие не должно копиться для offline-клиента: {silence}"
    finally:
        await ws2.close()
    assert await wait_feed(b_tok, post_id, FEED_TIMEOUT), \
        "offline-клиент должен догнать ленту через REST"


async def scenario_invalid_token() -> None:
    rejected = False
    try:
        await connect(WS_URL, additional_headers={"Authorization": "Bearer garbage-token"})
    except Exception as exc:  # InvalidStatus(403) или закрытие после accept
        rejected = True
        print(f"    handshake отклонён: {type(exc).__name__}")
    assert rejected, "битый токен не должен допускаться до подписки"


async def scenario_fallback() -> None:
    """Брокер остановлен (--expect-fallback): API не падает, лента
    материализуется синхронным fan-out. Прогрев ленты B обязателен:
    при тёплой ленте fallback пишет тело поста в кэш — регрессия
    «author_user_id int» ловится именно здесь."""
    s = uuid.uuid4().hex[:8]
    a_id, a_tok = register(f"a_{s}")
    b_id, b_tok = register(f"b_{s}")
    assert client.put(f"/friend/add/{b_id}", headers=auth(a_tok)).status_code == 200
    # Прогрев: чтение холодного ключа ленты создаёт его (rebuild из БД).
    assert client.get("/post/feed?limit=1", headers=auth(b_tok)).status_code == 200

    post_id = make_post(a_tok, "fallback без брокера")
    assert await wait_feed(b_tok, post_id, FEED_TIMEOUT), \
        "при недоступном брокере fan-out обязан выполняться синхронно"
    r = client.get(f"/post/get/{post_id}", headers=auth(b_tok))
    assert r.status_code == 200, f"тело поста после fallback: {r.status_code}"
    assert r.json()["text"] == "fallback без брокера", \
        "тело поста в кэше должно быть в API-формате (author строкой)"


def httpx_get_json(raw: str) -> dict:
    return json.loads(raw)


async def main_async(expect_fallback: bool) -> int:
    scenarios = []
    if expect_fallback:
        scenarios = [("fallback", scenario_fallback)]
    else:
        scenarios = [
            ("targeted_delivery", scenario_targeted_delivery),
            ("multi_tab", scenario_multi_tab),
            ("offline_reconnect", scenario_offline_reconnect),
            ("invalid_token", scenario_invalid_token),
        ]
    failed = 0
    for name, fn in scenarios:
        try:
            await fn()
            print(f"PASS {name}", flush=True)
        except Exception:
            failed += 1
            print(f"FAIL {name}", flush=True)
            import traceback
            traceback.print_exc()
    print(f"итого: {len(scenarios) - failed}/{len(scenarios)} PASS", flush=True)
    return 1 if failed else 0


def main() -> None:
    parser = argparse.ArgumentParser(description="Проверка WebSocket-ленты")
    parser.add_argument("--expect-fallback", action="store_true",
                        help="брокер остановлен: проверяется только sync fallback")
    args = parser.parse_args()
    sys.exit(asyncio.run(main_async(args.expect_fallback)))


if __name__ == "__main__":
    main()
