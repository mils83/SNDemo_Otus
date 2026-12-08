# -*- coding: utf-8 -*-
"""Юнит-тесты HTTP-клиента фасада (httpx.MockTransport, без сети)."""
import json
import time

import httpx
import pytest

import chat_client
import request_id


def _use_transport(monkeypatch, handler):
    """Подменить транспорт httpx: запросы не уходят в сеть."""
    monkeypatch.setattr(chat_client, "_TRANSPORT", httpx.MockTransport(handler))


def _message(message_id, text):
    return {
        "id": message_id, "from": "1", "to": "2",
        "text": text, "created_at": float(message_id),
    }


def test_proxy_send_forwards_headers(monkeypatch):
    seen = {}

    def handler(request):
        seen["path"] = request.url.path
        seen["authorization"] = request.headers.get("authorization")
        seen["request_id"] = request.headers.get("x-request-id")
        seen["body"] = json.loads(request.content)
        return httpx.Response(201, json={"id": 42, "created_at": 1733664000.0})

    _use_transport(monkeypatch, handler)
    token = request_id._request_id.set("rid-42")
    try:
        status, body = chat_client.proxy_send(2, "привет", "Bearer test-token")
    finally:
        request_id._request_id.reset(token)

    assert status == 201
    assert body == {"id": 42, "created_at": 1733664000.0}
    assert seen["path"] == "/v1/dialogs/2/messages"
    assert seen["authorization"] == "Bearer test-token"
    assert seen["request_id"] == "rid-42"
    assert seen["body"] == {"text": "привет"}


def test_proxy_send_timeout_raises(monkeypatch):
    def handler(request):
        time.sleep(0.01)
        raise httpx.ReadTimeout("chat не ответил вовремя", request=request)

    _use_transport(monkeypatch, handler)

    with pytest.raises(chat_client.ChatUnavailable):
        chat_client.proxy_send(2, "привет", "Bearer test-token")


def test_proxy_send_network_error_raises(monkeypatch):
    def handler(request):
        raise httpx.ConnectError("chat недоступен", request=request)

    _use_transport(monkeypatch, handler)

    with pytest.raises(chat_client.ChatUnavailable):
        chat_client.proxy_send(2, "привет", "Bearer test-token")


def test_proxy_send_returns_4xx_for_facade_mapping(monkeypatch):
    def handler(request):
        return httpx.Response(
            400, json={"detail": "Нельзя отправить сообщение самому себе"})

    _use_transport(monkeypatch, handler)

    status, body = chat_client.proxy_send(1, "самому себе", "Bearer test-token")

    assert status == 400
    assert body == {"detail": "Нельзя отправить сообщение самому себе"}


def test_proxy_list_pages_through(monkeypatch):
    pages = {
        None: ([_message(9, "девятое"), _message(8, "восьмое")], True),
        8: ([_message(7, "седьмое"), _message(6, "шестое")], True),
        6: ([_message(5, "пятое")], False),
    }
    seen = []

    def handler(request):
        params = request.url.params
        before_id = params.get("before_id")
        cursor = int(before_id) if before_id is not None else None
        seen.append((request.url.path, params.get("limit"), cursor,
                     request.headers.get("x-request-id")))
        messages, has_more = pages[cursor]
        return httpx.Response(
            200, json={"messages": messages, "has_more": has_more})

    _use_transport(monkeypatch, handler)

    messages = chat_client.proxy_list(1, 2, "Bearer test-token")

    assert [m["id"] for m in messages] == [9, 8, 7, 6, 5]
    assert [s[2] for s in seen] == [None, 8, 6]
    assert [s[0] for s in seen] == ["/v1/dialogs/2/messages"] * 3
    assert [s[1] for s in seen] == ["200"] * 3
    # Весь диалог листается с одним X-Request-Id, чтобы в логах чата
    # он был одной цепочкой.
    assert len({s[3] for s in seen}) == 1
    assert seen[0][3]


def test_proxy_list_503_raises(monkeypatch):
    def handler(request):
        return httpx.Response(
            503, json={"detail": "Dialog storage unavailable"})

    _use_transport(monkeypatch, handler)

    with pytest.raises(chat_client.ChatUnavailable):
        chat_client.proxy_list(1, 2, "Bearer test-token")
