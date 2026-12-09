# -*- coding: utf-8 -*-
"""Юнит-тесты read/unread API чата (фейки store и counter_client).

Эндпоинты не ходят ни в PostgreSQL, ни в Tarantool, ни в counter: хранилище
и HTTP-клиент счётчиков подменяются фейками, пользователь — dependency
override. Проверяется контракт: ответы, fallback на фактический подсчёт и
поведение postgres-baseline (501).
"""
import pytest
from fastapi.testclient import TestClient

import chat.main as chat_main
from chat.main import app
from chat.store import BackendUnavailable
from counter_client import CounterRejected, CounterUnavailable


class FakeStore:
    """Фейк chat.store: backend, read_state-операции и фактический подсчёт."""

    def __init__(self):
        self.backend_value = "tarantool"
        self.marked = []
        self.actual_calls = []
        self.total_calls = []
        self.mark_result = {
            "ok": True, "marked": 5, "last_read_id": 15, "outbox_id": 7,
        }
        self.mark_error = None
        self.actual = {}
        self.actual_error = None
        self.actual_all = {"dialogs": [], "total": 0}
        self.actual_all_error = None

    def backend(self):
        return self.backend_value

    def mark_read(self, a, b, last_read_id=None):
        self.marked.append((a, b, last_read_id))
        if self.mark_error is not None:
            raise self.mark_error
        return dict(self.mark_result)

    def actual_unread(self, a, b):
        self.actual_calls.append((a, b))
        if self.actual_error is not None:
            raise self.actual_error
        return self.actual.get((a, b), 0)

    def actual_unread_all(self, user_id):
        self.total_calls.append(user_id)
        if self.actual_all_error is not None:
            raise self.actual_all_error
        return self.actual_all


class FakeCounter:
    """Фейк counter_client: get_one отдаёт значение из словаря."""

    def __init__(self):
        self.calls = []
        self.values = {}
        self.error = None

    def get_one(self, namespace, key):
        self.calls.append((namespace, key))
        if self.error is not None:
            raise self.error
        return {
            "namespace": namespace,
            "key": key,
            "value": self.values.get(key, 0),
            "version": 1,
            "exists": key in self.values,
        }


@pytest.fixture
def fake_store(monkeypatch):
    fake = FakeStore()
    monkeypatch.setattr(chat_main, "store", fake)
    return fake


@pytest.fixture
def fake_counter(monkeypatch):
    fake = FakeCounter()
    monkeypatch.setattr(chat_main, "counter_client", fake)
    return fake


@pytest.fixture
def client(monkeypatch):
    """TestClient от имени пользователя 1, получатель 2 существует."""
    app.dependency_overrides[chat_main.get_current_user_id] = lambda: 1
    monkeypatch.setattr(chat_main, "_user_exists", lambda user_id: True)
    with TestClient(app) as test_client:
        yield test_client
    app.dependency_overrides.clear()


# --- POST /v1/dialogs/{user_id}/read ----------------------------------------

def test_read_marks_and_returns(client, fake_store):
    r = client.post("/v1/dialogs/2/read", json={"last_read_id": 15})

    assert r.status_code == 200
    assert r.json() == {"last_read_id": 15, "marked": 5, "outbox_id": 7}
    assert fake_store.marked == [(1, 2, 15)]


def test_read_without_body_marks_all(client, fake_store):
    """Пустое тело/null — отметить всё текущее (last_read_id=None)."""
    fake_store.mark_result = {
        "ok": True, "marked": 2, "last_read_id": 7, "outbox_id": None,
    }

    r = client.post("/v1/dialogs/2/read", json={"last_read_id": None})

    assert r.status_code == 200
    assert r.json() == {"last_read_id": 7, "marked": 2, "outbox_id": None}
    assert fake_store.marked == [(1, 2, None)]


def test_read_negative_id_422(client, fake_store):
    r = client.post("/v1/dialogs/2/read", json={"last_read_id": -1})

    assert r.status_code == 422
    assert fake_store.marked == []


def test_read_unknown_id_400(client, fake_store):
    fake_store.mark_result = {"ok": False, "error": "not_in_dialog"}

    r = client.post("/v1/dialogs/2/read", json={"last_read_id": 999})

    assert r.status_code == 400


def test_read_recipient_missing_404(client, fake_store, monkeypatch):
    monkeypatch.setattr(chat_main, "_user_exists", lambda user_id: False)

    r = client.post("/v1/dialogs/999/read", json={"last_read_id": 1})

    assert r.status_code == 404
    assert fake_store.marked == []


def test_read_backend_unavailable_503(client, fake_store):
    fake_store.mark_error = BackendUnavailable("tarantool down")

    r = client.post("/v1/dialogs/2/read", json={"last_read_id": 15})

    assert r.status_code == 503
    assert r.json() == {"detail": "Dialog storage unavailable"}


# --- GET /v1/dialogs/{user_id}/unread ---------------------------------------

def test_unread_counter_value(client, fake_counter):
    fake_counter.values["1:1:2"] = 3

    r = client.get("/v1/dialogs/2/unread")

    assert r.status_code == 200
    assert r.json() == {"unread": 3, "source": "counter"}
    assert fake_counter.calls == [("unread", "1:1:2")]


def test_unread_counter_down_falls_back_to_actual(client, fake_store, fake_counter):
    fake_counter.error = CounterUnavailable("counter down")
    fake_store.actual[(1, 2)] = 4

    r = client.get("/v1/dialogs/2/unread")

    assert r.status_code == 200
    assert r.json() == {"unread": 4, "source": "actual"}
    assert fake_store.actual_calls == [(1, 2)]


def test_unread_counter_rejected_falls_back_to_actual(
    client, fake_store, fake_counter
):
    """401/403/429 от counter — деградация к actual, а не 500."""
    fake_counter.error = CounterRejected({"detail": "invalid token"}, 401)
    fake_store.actual[(1, 2)] = 4

    r = client.get("/v1/dialogs/2/unread")

    assert r.status_code == 200
    assert r.json() == {"unread": 4, "source": "actual"}
    assert fake_store.actual_calls == [(1, 2)]


def test_unread_negative_clamped_to_zero(client, fake_counter):
    fake_counter.values["1:1:2"] = -3

    r = client.get("/v1/dialogs/2/unread")

    assert r.status_code == 200
    assert r.json() == {"unread": 0, "source": "counter"}


def test_unread_fallback_storage_down_503(client, fake_store, fake_counter):
    fake_counter.error = CounterUnavailable("counter down")
    fake_store.actual_error = BackendUnavailable("tarantool down")

    r = client.get("/v1/dialogs/2/unread")

    assert r.status_code == 503


# --- GET /v1/users/me/unread ------------------------------------------------

def test_total_unread_counter(client, fake_counter):
    fake_counter.values["1:total"] = 7

    r = client.get("/v1/users/me/unread")

    assert r.status_code == 200
    assert r.json() == {"unread": 7, "source": "counter"}
    assert fake_counter.calls == [("unread", "1:total")]


def test_total_fallback(client, fake_store, fake_counter):
    fake_counter.error = CounterUnavailable("counter down")
    fake_store.actual_all = {
        "dialogs": [
            {"dialog_id": "1:2", "peer_id": 2, "unread": 4, "last_read_id": 1},
            {"dialog_id": "1:3", "peer_id": 3, "unread": 5, "last_read_id": 0},
        ],
        "total": 9,
    }

    r = client.get("/v1/users/me/unread")

    assert r.status_code == 200
    assert r.json() == {"unread": 9, "source": "actual"}
    assert fake_store.total_calls == [1]


# --- postgres-baseline ------------------------------------------------------

def test_postgres_backend_501(client, fake_store, fake_counter):
    fake_store.backend_value = "postgres"

    read = client.post("/v1/dialogs/2/read", json={"last_read_id": 15})
    dialog = client.get("/v1/dialogs/2/unread")
    total = client.get("/v1/users/me/unread")

    expected = {"detail": "counter integration requires DIALOGS_BACKEND=tarantool"}
    for response in (read, dialog, total):
        assert response.status_code == 501
        assert response.json() == expected
    # В postgres-режиме ни хранилище, ни counter не трогаем.
    assert fake_store.marked == []
    assert fake_store.actual_calls == []
    assert fake_store.total_calls == []
    assert fake_counter.calls == []
