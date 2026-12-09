# -*- coding: utf-8 -*-
"""Юнит-тесты FastAPI-приложения чат-сервиса (TestClient, без сети и БД).

Токен подменяется dependency_overrides, существование получателя и хранилище —
monkeypatch-фейками, поэтому тесты не ходят ни в PostgreSQL, ни в Tarantool.
"""
import pytest
from fastapi.testclient import TestClient

import chat.main as chat_main
from auth import create_access_token
from chat.main import app
from chat.store import BackendUnavailable


class FakeStore:
    """Фейк chat.store: записывает вызовы и отдаёт заготовленный результат."""

    def __init__(self):
        self.sent = []
        self.listed = []
        self.send_result = {"ok": True, "id": 42, "created_at": 1733664000.0}
        self.send_error = None
        self.list_result = {"messages": [], "has_more": False}
        self.list_error = None

    def send(self, sender_id, recipient_id, text):
        self.sent.append((sender_id, recipient_id, text))
        if self.send_error is not None:
            raise self.send_error
        return self.send_result

    def list_messages(self, a, b, limit=50, before_id=None):
        self.listed.append((a, b, limit, before_id))
        if self.list_error is not None:
            raise self.list_error
        return self.list_result


@pytest.fixture
def fake_store(monkeypatch):
    fake = FakeStore()
    monkeypatch.setattr(chat_main, "store", fake)
    return fake


@pytest.fixture
def client(monkeypatch):
    """TestClient с авторизованным пользователем 1 и существующим получателем."""
    app.dependency_overrides[chat_main.get_current_user_id] = lambda: 1
    monkeypatch.setattr(chat_main, "_user_exists", lambda user_id: True)
    with TestClient(app) as test_client:
        yield test_client
    app.dependency_overrides.clear()


# --- POST /v1/dialogs/{user_id}/messages ------------------------------------

def test_send_201(client, fake_store):
    r = client.post("/v1/dialogs/2/messages", json={"text": "привет"})

    assert r.status_code == 201
    assert r.json() == {"id": 42, "created_at": 1733664000.0}
    assert fake_store.sent == [(1, 2, "привет")]


def test_send_self_400(client, fake_store):
    fake_store.send_result = {"ok": False, "error": "self"}

    r = client.post("/v1/dialogs/1/messages", json={"text": "самому себе"})

    assert r.status_code == 400
    assert r.json() == {"detail": "Нельзя отправить сообщение самому себе"}


def test_send_unavailable_503(client, fake_store):
    fake_store.send_error = BackendUnavailable("tarantool down")

    r = client.post("/v1/dialogs/2/messages", json={"text": "привет"})

    assert r.status_code == 503
    assert r.json() == {"detail": "Dialog storage unavailable"}


def test_send_recipient_missing_404(client, fake_store, monkeypatch):
    monkeypatch.setattr(chat_main, "_user_exists", lambda user_id: False)

    r = client.post("/v1/dialogs/2/messages", json={"text": "привет"})

    assert r.status_code == 404
    assert r.json() == {"detail": "User not found"}
    # 404 проверяется до обращения к хранилищу (приоритет над 503).
    assert fake_store.sent == []


# --- GET /v1/dialogs/{user_id}/messages -------------------------------------

def test_list_ok(client, fake_store):
    page = {
        "messages": [
            {"id": 42, "from": "1", "to": "2", "text": "привет",
             "created_at": 1733664000.0},
        ],
        "has_more": True,
    }
    fake_store.list_result = page

    r = client.get("/v1/dialogs/2/messages",
                   params={"limit": 10, "before_id": 99})

    assert r.status_code == 200
    assert r.json() == page
    assert fake_store.listed == [(1, 2, 10, 99)]


def test_list_defaults(client, fake_store):
    r = client.get("/v1/dialogs/2/messages")

    assert r.status_code == 200
    assert fake_store.listed == [(1, 2, 50, None)]


@pytest.mark.parametrize("limit", [0, 201])
def test_list_limit_bounds(client, fake_store, limit):
    r = client.get("/v1/dialogs/2/messages", params={"limit": limit})

    assert r.status_code == 422
    assert fake_store.listed == []


def test_list_before_id_bounds(client, fake_store):
    r = client.get("/v1/dialogs/2/messages", params={"before_id": 0})

    assert r.status_code == 422
    assert fake_store.listed == []


def test_list_recipient_missing_404(client, fake_store, monkeypatch):
    monkeypatch.setattr(chat_main, "_user_exists", lambda user_id: False)

    r = client.get("/v1/dialogs/2/messages")

    assert r.status_code == 404
    assert r.json() == {"detail": "User not found"}
    assert fake_store.listed == []


def test_list_unavailable_503(client, fake_store):
    fake_store.list_error = BackendUnavailable("tarantool down")

    r = client.get("/v1/dialogs/2/messages")

    assert r.status_code == 503
    assert r.json() == {"detail": "Dialog storage unavailable"}


# --- Авторизация и служебные роуты ------------------------------------------

def test_no_token_401():
    """Без Authorization OAuth2PasswordBearer сам отвечает 401 до обработчика."""
    with TestClient(app) as anonymous:
        r = anonymous.post("/v1/dialogs/2/messages", json={"text": "привет"})

    assert r.status_code == 401
    assert r.headers["www-authenticate"] == "Bearer"


def test_invalid_token_401():
    with TestClient(app) as anonymous:
        r = anonymous.post(
            "/v1/dialogs/2/messages",
            json={"text": "привет"},
            headers={"Authorization": "Bearer not-a-jwt"},
        )

    assert r.status_code == 401
    assert r.json() == {"detail": "Could not validate credentials"}
    assert r.headers["www-authenticate"] == "Bearer"


def test_invalid_uid_claim_401(fake_store):
    """Кривой claim uid — 401, а не 500 от int()."""
    token = create_access_token({"sub": "old-name", "uid": "broken"})

    with TestClient(app) as real_auth:
        r = real_auth.post(
            "/v1/dialogs/2/messages",
            json={"text": "привет"},
            headers={"Authorization": f"Bearer {token}"},
        )

    assert r.status_code == 401
    assert r.json() == {"detail": "Could not validate credentials"}
    assert r.headers["www-authenticate"] == "Bearer"
    assert fake_store.sent == []


def test_valid_token_uid_used(fake_store, monkeypatch):
    """Claim uid — пользователь из токена, без запроса к users."""
    monkeypatch.setattr(chat_main, "_user_exists", lambda user_id: True)
    token = create_access_token({"sub": "old-name", "uid": 7})

    with TestClient(app) as real_auth:
        r = real_auth.post(
            "/v1/dialogs/2/messages",
            json={"text": "привет"},
            headers={"Authorization": f"Bearer {token}"},
        )

    assert r.status_code == 201
    assert fake_store.sent == [(7, 2, "привет")]


def test_token_without_uid_falls_back_to_db(fake_store, monkeypatch):
    """Старый токен без uid: sub → SELECT id FROM users WHERE username = %s."""
    class FakeCursor:
        def __init__(self):
            self.queries = []

        def execute(self, sql, params=()):
            self.queries.append((sql, params))

        def fetchone(self):
            return {"id": 5}

        def close(self):
            pass

    class FakeConn:
        def __init__(self):
            self.cur = FakeCursor()

        def cursor(self):
            return self.cur

    conn = FakeConn()
    monkeypatch.setattr(chat_main, "get_db_connection", lambda: conn)
    monkeypatch.setattr(chat_main, "put_db_connection", lambda c: None)
    monkeypatch.setattr(chat_main, "_user_exists", lambda user_id: True)
    token = create_access_token({"sub": "old-name"})

    with TestClient(app) as real_auth:
        r = real_auth.post(
            "/v1/dialogs/2/messages",
            json={"text": "привет"},
            headers={"Authorization": f"Bearer {token}"},
        )

    assert r.status_code == 201
    assert fake_store.sent == [(5, 2, "привет")]
    assert conn.cur.queries == [
        ("SELECT id FROM users WHERE username = %s", ("old-name",)),
    ]


def test_healthz_without_auth():
    with TestClient(app) as anonymous:
        r = anonymous.get("/healthz")

    assert r.status_code == 200
    assert r.json() == {"status": "ok"}


def test_metrics_exposed():
    with TestClient(app) as anonymous:
        r = anonymous.get("/metrics")

    assert r.status_code == 200
    assert "text/plain" in r.headers["content-type"]
    assert b"python_info" in r.content


def test_request_id_header_passthrough():
    with TestClient(app) as anonymous:
        r = anonymous.get("/healthz", headers={"X-Request-Id": "abc-123"})

    assert r.headers["x-request-id"] == "abc-123"
