# -*- coding: utf-8 -*-
"""Тесты прокси-фасада старого API /dialog/* (TestClient, без сети и БД).

Токен подменяется dependency_overrides, чат-клиент — фейком, проверка
получателя в users — фейковым соединением с курсором.
"""
import logging

import pytest
from fastapi.testclient import TestClient

import main
import request_id
from chat_client import ChatUnavailable


class FakeChatClient:
    """Фейк chat_client: фиксирует вызовы и отдаёт заготовленный ответ."""

    def __init__(self):
        self.sent = []
        self.listed = []
        self.request_ids = []
        self.send_result = (201, {"id": 42, "created_at": 1733664000.0})
        self.send_error = None
        self.list_result = []
        self.list_error = None

    def proxy_send(self, recipient_id, text, auth_header):
        self.sent.append((recipient_id, text, auth_header))
        self.request_ids.append(request_id.get_request_id())
        if self.send_error is not None:
            raise self.send_error
        return self.send_result

    def proxy_list(self, a, b, auth_header):
        self.listed.append((a, b, auth_header))
        self.request_ids.append(request_id.get_request_id())
        if self.list_error is not None:
            raise self.list_error
        return self.list_result


class FakeCursor:
    def __init__(self, state):
        self.state = state
        self.executed = []

    def execute(self, sql, params=()):
        self.executed.append((sql, params))

    def fetchone(self):
        return self.state["recipient"]

    def close(self):
        pass


class FakeConn:
    def __init__(self, state):
        self.state = state
        self.cur = FakeCursor(state)

    def cursor(self):
        return self.cur


@pytest.fixture
def fake_db(monkeypatch):
    """Фейк get_db_connection: state["recipient"] — результат SELECT в users."""
    state = {"recipient": {"id": 2}}
    conn = FakeConn(state)
    monkeypatch.setattr(main, "get_db_connection", lambda: conn)
    monkeypatch.setattr(main, "put_db_connection", lambda c: None)
    return state


@pytest.fixture
def fake_chat(monkeypatch):
    fake = FakeChatClient()
    # Фасад ловит chat_client.ChatUnavailable, поэтому фейк должен отдавать
    # тот же класс исключения.
    fake.ChatUnavailable = ChatUnavailable
    monkeypatch.setattr(main, "chat_client", fake)
    return fake


@pytest.fixture
def client():
    """TestClient с текущим пользователем 1; Authorization читается фасадом."""
    main.app.dependency_overrides[main.get_current_user_id] = lambda: 1
    with TestClient(main.app) as test_client:
        yield test_client
    main.app.dependency_overrides.clear()


AUTH = {"Authorization": "Bearer old-token"}


def test_send_ok_maps_201_to_200(client, fake_chat, fake_db):
    r = client.post("/dialog/2/send", json={"text": "привет"}, headers=AUTH)

    assert r.status_code == 200
    assert r.json() == {"message": "Сообщение отправлено"}
    # Сырой Authorization проброшен в чат-сервис как есть.
    assert fake_chat.sent == [(2, "привет", "Bearer old-token")]


def test_request_id_reaches_chat_client_and_response(client, fake_chat, fake_db):
    """Входящий X-Request-Id виден chat_client и возвращается в ответе."""
    r = client.post(
        "/dialog/2/send", json={"text": "привет"},
        headers={**AUTH, "X-Request-Id": "trace-42"},
    )

    assert r.status_code == 200
    assert r.headers["x-request-id"] == "trace-42"
    assert fake_chat.request_ids == ["trace-42"]


def test_request_id_logged(client, fake_chat, fake_db, caplog):
    """Middleware пишет INFO-строку с request_id/method/path/status."""
    with caplog.at_level(logging.INFO, logger="request_id"):
        r = client.post(
            "/dialog/2/send", json={"text": "привет"},
            headers={**AUTH, "X-Request-Id": "trace-log"},
        )

    assert r.status_code == 200
    messages = [record.getMessage() for record in caplog.records
                if record.name == "request_id"]
    assert any(
        "request_id=trace-log" in message
        and "method=POST" in message
        and "path=/dialog/2/send" in message
        and "status=200" in message
        for message in messages
    )


def test_send_proxy_400_mapped(client, fake_chat, fake_db):
    """400 от v1 (гонка/своя проверка чата) пробрасывается фасадом как есть."""
    fake_chat.send_result = (
        400, {"detail": "Нельзя отправить сообщение самому себе"})

    r = client.post("/dialog/2/send", json={"text": "самому себе"}, headers=AUTH)

    assert r.status_code == 400
    assert r.json() == {"detail": "Нельзя отправить сообщение самому себе"}
    assert fake_chat.sent == [(2, "самому себе", "Bearer old-token")]


def test_send_self_400_before_proxy_when_chat_down(client, fake_chat, fake_db):
    """Self-send отдаёт старый 400 до прокси даже при недоступном чате."""
    fake_chat.send_error = ChatUnavailable("chat down")

    r = client.post("/dialog/1/send", json={"text": "самому себе"}, headers=AUTH)

    assert r.status_code == 400
    assert r.json() == {"detail": "Нельзя отправить сообщение самому себе"}
    assert fake_chat.sent == []


def test_send_unavailable_503(client, fake_chat, fake_db):
    fake_chat.send_error = ChatUnavailable("chat down")

    r = client.post("/dialog/2/send", json={"text": "привет"}, headers=AUTH)

    assert r.status_code == 503
    assert r.json() == {"detail": "Dialog storage unavailable"}


def test_send_chat_404_maps_404(client, fake_chat, fake_db):
    fake_chat.send_result = (404, {"detail": "User not found"})

    r = client.post("/dialog/2/send", json={"text": "привет"}, headers=AUTH)

    assert r.status_code == 404
    assert r.json() == {"detail": "User not found"}


def test_list_maps_and_reverses(client, fake_chat, fake_db):
    fake_chat.list_result = [
        {"id": 3, "from": "1", "to": "2", "text": "третье", "created_at": 3.0},
        {"id": 2, "from": "2", "to": "1", "text": "второе", "created_at": 2.0},
        {"id": 1, "from": "1", "to": "2", "text": "первое", "created_at": 1.0},
    ]

    r = client.get("/dialog/2/list", headers=AUTH)

    assert r.status_code == 200
    # v1 newest-first -> старый API: хронологически, без id/created_at.
    assert r.json() == [
        {"from": "1", "to": "2", "text": "первое"},
        {"from": "2", "to": "1", "text": "второе"},
        {"from": "1", "to": "2", "text": "третье"},
    ]
    assert fake_chat.listed == [(1, 2, "Bearer old-token")]


def test_list_empty(client, fake_chat, fake_db):
    r = client.get("/dialog/2/list", headers=AUTH)

    assert r.status_code == 200
    assert r.json() == []


def test_list_unavailable_503(client, fake_chat, fake_db):
    fake_chat.list_error = ChatUnavailable("chat down")

    r = client.get("/dialog/2/list", headers=AUTH)

    assert r.status_code == 503
    assert r.json() == {"detail": "Dialog storage unavailable"}


def test_recipient_404_before_proxy(client, fake_chat, fake_db):
    fake_db["recipient"] = None

    r = client.post("/dialog/2/send", json={"text": "привет"}, headers=AUTH)

    assert r.status_code == 404
    assert r.json() == {"detail": "User not found"}
    # 404 получателя проверяется в монолите до прокси (приоритет над 503).
    assert fake_chat.sent == []


def test_list_recipient_404_before_proxy(client, fake_chat, fake_db):
    fake_db["recipient"] = None

    r = client.get("/dialog/2/list", headers=AUTH)

    assert r.status_code == 404
    assert r.json() == {"detail": "User not found"}
    assert fake_chat.listed == []
