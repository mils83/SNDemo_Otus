# -*- coding: utf-8 -*-
"""Юнит-тесты слоя выбора бэкенда диалогов (без сети и БД)."""
import pytest

import dialog_store


class FakeCursor:
    def __init__(self):
        self.executed = []
        self._rows = []

    def execute(self, sql, params=()):
        self.executed.append((sql, params))

    def fetchall(self):
        return self._rows

    def close(self):
        pass


class FakeConn:
    def __init__(self):
        self.cur = FakeCursor()
        self.committed = False
        self.rolled = False

    def cursor(self):
        return self.cur

    def commit(self):
        self.committed = True

    def rollback(self):
        self.rolled = True


@pytest.fixture
def fake_db(monkeypatch):
    conn = FakeConn()

    def get_conn(*args, **kwargs):
        return conn

    monkeypatch.setattr(dialog_store, "get_db_connection", get_conn)
    monkeypatch.setattr(dialog_store, "put_db_connection", lambda c: None)
    return conn


def test_backend_default(monkeypatch):
    monkeypatch.delenv("DIALOGS_BACKEND", raising=False)
    assert dialog_store.backend() == "tarantool"


def test_backend_env(monkeypatch):
    monkeypatch.setenv("DIALOGS_BACKEND", "postgres")
    assert dialog_store.backend() == "postgres"


def test_backend_unknown(monkeypatch):
    monkeypatch.setenv("DIALOGS_BACKEND", "postgresql")
    with pytest.raises(ValueError):
        dialog_store.backend()


def test_tt_call_network_error_resets(monkeypatch):
    class FakeConn:
        def call(self, *args):
            raise dialog_store.tarantool.error.NetworkError("boom")

    monkeypatch.setattr(dialog_store, "_tt", lambda: FakeConn())
    dialog_store._local.conn = object()
    with pytest.raises(dialog_store.BackendUnavailable):
        dialog_store._tt_call("dialog_send", (1, 2, "x"))
    assert getattr(dialog_store._local, "conn", None) is None


def test_tt_call_database_error_is_500(monkeypatch):
    class FakeConn:
        def call(self, *args):
            raise dialog_store.tarantool.error.DatabaseError(1, "bad")

    monkeypatch.setattr(dialog_store, "_tt", lambda: FakeConn())
    with pytest.raises(RuntimeError):
        dialog_store._tt_call("dialog_send", (1, 2, "x"))


def test_send_self_tarantool(monkeypatch):
    monkeypatch.setenv("DIALOGS_BACKEND", "tarantool")
    monkeypatch.setattr(dialog_store, "_tt_call",
                        lambda name, args: [{"ok": False, "error": "self"}])
    assert dialog_store.send(1, 1, "x") == "self"


def test_send_ok_tarantool(monkeypatch):
    monkeypatch.setenv("DIALOGS_BACKEND", "tarantool")
    monkeypatch.setattr(dialog_store, "_tt_call",
                        lambda name, args: [{"ok": True, "id": 7}])
    assert dialog_store.send(1, 2, "hi") == "ok"


def test_send_unavailable(monkeypatch):
    monkeypatch.setenv("DIALOGS_BACKEND", "tarantool")

    def boom(name, args):
        raise dialog_store.BackendUnavailable("down")

    monkeypatch.setattr(dialog_store, "_tt_call", boom)
    with pytest.raises(dialog_store.BackendUnavailable):
        dialog_store.send(1, 2, "hi")


def test_list_tarantool_mapping(monkeypatch):
    monkeypatch.setenv("DIALOGS_BACKEND", "tarantool")
    monkeypatch.setattr(dialog_store, "_tt_call", lambda name, args: [
        [{"from": "1", "to": "2", "text": "a"}]
    ])
    assert dialog_store.list_messages(2, 1) == [{"from": "1", "to": "2", "text": "a"}]


def test_pg_send_self(monkeypatch, fake_db):
    monkeypatch.setenv("DIALOGS_BACKEND", "postgres")
    assert dialog_store.send(1, 1, "x") == "self"
    assert not any("INSERT" in sql for sql, _ in fake_db.cur.executed)


def test_pg_send_inserts(monkeypatch, fake_db):
    monkeypatch.setenv("DIALOGS_BACKEND", "postgres")
    assert dialog_store.send(1, 2, "hi") == "ok"
    sql, params = fake_db.cur.executed[-1]
    assert "INSERT INTO messages" in sql
    assert params == ("1:2", 1, 2, "hi")
    assert fake_db.committed


def test_pg_list_mapping(monkeypatch, fake_db):
    monkeypatch.setenv("DIALOGS_BACKEND", "postgres")
    fake_db.cur._rows = [{"sender_id": 1, "recipient_id": 2, "text": "a"}]
    assert dialog_store.list_messages(2, 1) == [{"from": "1", "to": "2", "text": "a"}]
