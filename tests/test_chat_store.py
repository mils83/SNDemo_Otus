# -*- coding: utf-8 -*-
"""Юнит-тесты слоя хранения чат-сервиса (без сети и БД)."""
import builtins
from datetime import datetime, timezone
from decimal import Decimal

import pytest

from chat import store


class FakeCursor:
    def __init__(self):
        self.executed = []
        self._rows = []
        self._row = None

    def execute(self, sql, params=()):
        self.executed.append((sql, params))

    def fetchall(self):
        return self._rows

    def fetchone(self):
        return self._row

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

    monkeypatch.setattr(store, "get_db_connection", get_conn)
    monkeypatch.setattr(store, "put_db_connection", lambda c: None)
    return conn


# --- Бэкенд ---------------------------------------------------------------

def test_backend_default(monkeypatch):
    monkeypatch.delenv("DIALOGS_BACKEND", raising=False)
    assert store.backend() == "tarantool"


def test_backend_env(monkeypatch):
    monkeypatch.setenv("DIALOGS_BACKEND", "postgres")
    assert store.backend() == "postgres"


def test_backend_unknown(monkeypatch):
    monkeypatch.setenv("DIALOGS_BACKEND", "postgresql")
    with pytest.raises(ValueError):
        store.backend()


# --- Шардирование ---------------------------------------------------------

def test_shard_deterministic(monkeypatch):
    monkeypatch.setattr(store, "NODES", ["n1:3301", "n2:3301"])
    first = store.shard_index("1:2")
    assert first == store.shard_index("1:2")
    assert first in (0, 1)
    # 100 разных диалогов обязаны покрыть оба узла, иначе один узел простаивает.
    indexes = {store.shard_index(f"1:{user}") for user in range(100)}
    assert indexes == {0, 1}


def test_shard_not_python_hash(monkeypatch):
    monkeypatch.setattr(store, "NODES", ["n1:3301"])

    def forbidden_hash(*args, **kwargs):
        raise AssertionError("shard_index не должен использовать hash()")

    # Встроенный hash() рандомизирован между процессами — маршрут был бы
    # нестабилен; модуль обязан считать md5. Патчим hash() только на время
    # вызова: pytest сам хэширует id отчётов и не должен увидеть подмену.
    original_hash = builtins.hash
    builtins.hash = forbidden_hash
    try:
        index = store.shard_index("1:2")
    finally:
        builtins.hash = original_hash
    assert index == 0


# --- Tarantool ------------------------------------------------------------

def test_send_tarantool_ok(monkeypatch):
    monkeypatch.setenv("DIALOGS_BACKEND", "tarantool")
    monkeypatch.setattr(store, "NODES", ["n1:3301"])
    calls = []

    def fake_call(node_index, name, args):
        calls.append((node_index, name, args))
        return [{"ok": True, "id": 7, "created_at": 1733664000}]

    monkeypatch.setattr(store, "_tt_call", fake_call)
    result = store.send(1, 2, "hi")
    assert result == {"ok": True, "id": 7, "created_at": 1733664000}
    assert calls == [(store.shard_index("1:2"), "dialog_send", (1, 2, "hi"))]


def test_send_self(monkeypatch):
    monkeypatch.setenv("DIALOGS_BACKEND", "tarantool")
    monkeypatch.setattr(
        store, "_tt_call",
        lambda *args: pytest.fail("для сообщения самому себе UDF не вызывается"))
    assert store.send(5, 5, "x") == {"ok": False, "error": "self"}


def test_send_unavailable(monkeypatch):
    monkeypatch.setenv("DIALOGS_BACKEND", "tarantool")
    monkeypatch.setattr(store, "NODES", ["n1:3301"])

    class DeadConn:
        def __init__(self):
            self.closed = False

        def call(self, *args):
            raise store.tarantool.error.NetworkError("boom")

        def close(self):
            self.closed = True

    conn = DeadConn()
    node = store.shard_index("1:2")
    monkeypatch.setattr(store, "_tt", lambda node_index: conn)
    monkeypatch.setattr(store._local, "conns", {node: conn}, raising=False)

    with pytest.raises(store.BackendUnavailable):
        store.send(1, 2, "hi")
    # Сбойное соединение закрыто и выброшено: следующий вызов переподключится.
    assert conn.closed
    assert node not in store._local.conns


def test_list_tarantool_mapping(monkeypatch):
    monkeypatch.setenv("DIALOGS_BACKEND", "tarantool")
    monkeypatch.setattr(store, "NODES", ["n1:3301"])
    # Числа намеренно строками: _tt_list обязан привести id к int,
    # created_at — к float, как это делает _tt_send для ответа send.
    rows = [
        {"id": "30", "from": "2", "to": "1", "text": "c", "created_at": 30},
        {"id": "20", "from": "1", "to": "2", "text": "b", "created_at": 20},
        {"id": "10", "from": "2", "to": "1", "text": "a", "created_at": 10},
    ]
    expected = [
        {"id": 30, "from": "2", "to": "1", "text": "c", "created_at": 30.0},
        {"id": 20, "from": "1", "to": "2", "text": "b", "created_at": 20.0},
        {"id": 10, "from": "2", "to": "1", "text": "a", "created_at": 10.0},
    ]
    calls = []

    def fake_call(node_index, name, args):
        calls.append((node_index, name, args))
        return [rows]

    monkeypatch.setattr(store, "_tt_call", fake_call)

    page = store.list_messages(1, 2, limit=2)
    assert page == {"messages": expected[:2], "has_more": True}
    assert type(page["messages"][0]["id"]) is int
    assert type(page["messages"][0]["created_at"]) is float
    # UDF получает limit+1 строку: лишняя нужна для флага has_more.
    assert calls[0] == (store.shard_index("1:2"), "dialog_list",
                        (1, 2, 3, None))

    store.list_messages(1, 2, limit=2, before_id=20)
    assert calls[1][2] == (1, 2, 3, 20)

    full = store.list_messages(1, 2, limit=5)
    assert full == {"messages": expected, "has_more": False}


def test_tt_call_database_error_is_500(monkeypatch):
    class BrokenFuncConn:
        def call(self, *args):
            raise store.tarantool.error.DatabaseError(1, "bad")

    monkeypatch.setattr(store, "_tt", lambda node_index: BrokenFuncConn())
    with pytest.raises(RuntimeError):
        store._tt_call(0, "dialog_send", (1, 2, "x"))


def test_call_on_node(monkeypatch):
    monkeypatch.setattr(store, "NODES", ["n1:3301", "n2:3301"])
    calls = []

    def fake_call(node_index, name, args):
        calls.append((node_index, name, args))
        return [{"count": 5}]

    monkeypatch.setattr(store, "_tt_call", fake_call)
    assert store.call_on_node(1, "dialog_count", ()) == {"count": 5}
    assert calls == [(1, "dialog_count", ())]


# --- Read state, unread и outbox ------------------------------------------

def test_mark_read_marks_and_returns_outbox(monkeypatch):
    monkeypatch.setenv("DIALOGS_BACKEND", "tarantool")
    monkeypatch.setattr(store, "NODES", ["n1:3301"])
    calls = []

    def fake_call(node_index, name, args):
        calls.append((node_index, name, args))
        return [{"ok": True, "marked": 3, "last_read_id": 15, "outbox_id": 42}]

    monkeypatch.setattr(store, "_tt_call", fake_call)
    result = store.mark_read(2, 1, 15)
    assert result == {"ok": True, "marked": 3, "last_read_id": 15,
                      "outbox_id": 42}
    assert calls == [(store.shard_index("1:2"), "dialog_mark_read",
                      (2, 1, 15))]


def test_mark_read_without_outbox(monkeypatch):
    monkeypatch.setenv("DIALOGS_BACKEND", "tarantool")
    monkeypatch.setattr(store, "NODES", ["n1:3301"])
    monkeypatch.setattr(
        store, "_tt_call",
        lambda *args: [{"ok": True, "marked": 0, "last_read_id": 5}])
    assert store.mark_read(1, 2, 5) == {
        "ok": True, "marked": 0, "last_read_id": 5, "outbox_id": None}


def test_mark_read_not_in_dialog(monkeypatch):
    monkeypatch.setenv("DIALOGS_BACKEND", "tarantool")
    monkeypatch.setattr(store, "NODES", ["n1:3301"])
    monkeypatch.setattr(
        store, "_tt_call",
        lambda *args: [{"ok": False, "error": "not_in_dialog"}])
    assert store.mark_read(1, 2, 999) == {
        "ok": False, "error": "not_in_dialog"}


def test_actual_unread(monkeypatch):
    monkeypatch.setenv("DIALOGS_BACKEND", "tarantool")
    monkeypatch.setattr(store, "NODES", ["n1:3301"])
    calls = []

    def fake_call(node_index, name, args):
        calls.append((node_index, name, args))
        return [{"ok": True, "unread": "3", "last_read_id": 7}]

    monkeypatch.setattr(store, "_tt_call", fake_call)
    assert store.actual_unread(1, 2) == 3
    assert calls == [(store.shard_index("1:2"), "dialog_unread", (1, 2))]


def test_actual_unread_without_read_state(monkeypatch):
    monkeypatch.setenv("DIALOGS_BACKEND", "tarantool")
    monkeypatch.setattr(store, "NODES", ["n1:3301"])
    monkeypatch.setattr(
        store, "_tt_call",
        lambda *args: [{"ok": True, "unread": 0, "last_read_id": 0}])
    assert store.actual_unread(1, 2) == 0


def test_actual_unread_all_merges_nodes(monkeypatch):
    monkeypatch.setenv("DIALOGS_BACKEND", "tarantool")
    monkeypatch.setattr(store, "NODES", ["n1:3301", "n2:3301"])
    calls = []

    def fake_call(node_index, name, args):
        calls.append((node_index, name, args))
        if node_index == 0:
            return [{"ok": True, "total": 3, "dialogs": [
                {"dialog_id": "1:2", "peer_id": 2, "unread": 3,
                 "last_read_id": 5},
            ]}]
        return [{"ok": True, "total": 2, "dialogs": [
            {"dialog_id": "1:3", "peer_id": "3", "unread": "2",
             "last_read_id": "0"},
        ]}]

    monkeypatch.setattr(store, "_tt_call", fake_call)
    result = store.actual_unread_all(1)
    assert result == {
        "dialogs": [
            {"dialog_id": "1:2", "peer_id": 2, "unread": 3,
             "last_read_id": 5},
            {"dialog_id": "1:3", "peer_id": 3, "unread": 2,
             "last_read_id": 0},
        ],
        "total": 5,
    }
    assert calls == [(0, "dialog_unread_all", (1,)),
                     (1, "dialog_unread_all", (1,))]


def test_outbox_pending_mapping(monkeypatch):
    monkeypatch.setenv("DIALOGS_BACKEND", "tarantool")
    rows = [{
        "id": "7", "event_key": "key-1", "payload": "{\"operations\":[]}",
        "status": "pending", "attempts": "0", "next_attempt_at": "0",
        "last_error": "", "created_at": "123",
    }]
    calls = []

    def fake_call(node_index, name, args):
        calls.append((node_index, name, args))
        return [rows]

    monkeypatch.setattr(store, "_tt_call", fake_call)
    assert store.outbox_pending(1, limit=10) == [{
        "id": 7, "event_key": "key-1",
        "payload": "{\"operations\":[]}", "status": "pending",
        "attempts": 0, "next_attempt_at": 0, "last_error": "",
        "created_at": 123,
    }]
    assert calls == [(1, "counter_outbox_pending", (10,))]


def test_outbox_pending_empty(monkeypatch):
    monkeypatch.setenv("DIALOGS_BACKEND", "tarantool")
    monkeypatch.setattr(store, "_tt_call", lambda *args: [[]])
    assert store.outbox_pending(0) == []


def test_outbox_pending_count(monkeypatch):
    monkeypatch.setenv("DIALOGS_BACKEND", "tarantool")
    calls = []

    def fake_call(node_index, name, args):
        calls.append((node_index, name, args))
        return [{"count": "4"}]

    monkeypatch.setattr(store, "_tt_call", fake_call)
    assert store.outbox_pending_count(1) == 4
    assert calls == [(1, "counter_outbox_pending_count", ())]


def test_outbox_mark(monkeypatch):
    monkeypatch.setenv("DIALOGS_BACKEND", "tarantool")
    calls = []

    def fake_call(node_index, name, args):
        calls.append((node_index, name, args))
        return [{"ok": True, "id": args[0]}]

    monkeypatch.setattr(store, "_tt_call", fake_call)
    assert store.outbox_mark(1, 5, "sent", 1, 0) is None
    assert store.outbox_mark(0, 6, "pending", 2, 100, "boom") is None
    assert calls == [
        (1, "counter_outbox_mark", (5, "sent", 1, 0, "")),
        (0, "counter_outbox_mark", (6, "pending", 2, 100, "boom")),
    ]


def test_counter_wrappers_require_tarantool(monkeypatch):
    monkeypatch.setenv("DIALOGS_BACKEND", "postgres")
    monkeypatch.setattr(
        store, "_tt_call",
        lambda *args: pytest.fail("в postgres-режиме Tarantool не вызывается"))

    calls = [
        lambda: store.mark_read(1, 2),
        lambda: store.actual_unread(1, 2),
        lambda: store.actual_unread_all(1),
        lambda: store.outbox_pending(0),
        lambda: store.outbox_pending_count(0),
        lambda: store.outbox_mark(0, 1, "sent", 1, 0),
    ]
    for call in calls:
        with pytest.raises(RuntimeError,
                           match="counter integration requires tarantool"):
            call()


# --- PostgreSQL/Citus -----------------------------------------------------

def test_pg_send_inserts(monkeypatch, fake_db):
    monkeypatch.setenv("DIALOGS_BACKEND", "postgres")
    fake_db.cur._row = {
        "id": 7,
        "created_at": datetime.fromtimestamp(1733664000, tz=timezone.utc),
    }
    result = store.send(1, 2, "hi")
    assert result == {"ok": True, "id": 7, "created_at": 1733664000.0}
    sql, params = fake_db.cur.executed[-1]
    assert "INSERT INTO messages" in sql
    assert "RETURNING id, created_at" in sql
    assert params == ("1:2", 1, 2, "hi")
    assert fake_db.committed


def test_pg_list_pagination(monkeypatch, fake_db):
    monkeypatch.setenv("DIALOGS_BACKEND", "postgres")

    def row(message_id, sender_id, text, epoch):
        return {
            "id": message_id,
            "sender_id": sender_id,
            "recipient_id": 1,
            "text": text,
            "created_at": Decimal(str(epoch)),
        }

    # limit+1 строка: лишняя отбрасывается, has_more выставляется по длине.
    fake_db.cur._rows = [
        row(5, 2, "c", 1733664005.5),
        row(4, 1, "b", 1733664004.5),
        row(3, 2, "a", 1733664003.5),
    ]
    first = store.list_messages(1, 2, limit=2)
    assert first["has_more"] is True
    assert [m["id"] for m in first["messages"]] == [5, 4]
    assert first["messages"][0] == {
        "id": 5, "from": "2", "to": "1", "text": "c",
        "created_at": 1733664005.5,
    }
    sql, params = fake_db.cur.executed[-1]
    assert "WHERE dialog_id = %s" in sql
    assert "AND id < %s" not in sql
    assert "ORDER BY id DESC" in sql
    assert "LIMIT %s" in sql
    assert params == ("1:2", 3)

    fake_db.cur._rows = [
        row(2, 1, "d", 1733664002.5),
        row(1, 2, "e", 1733664001.5),
    ]
    second = store.list_messages(1, 2, limit=2, before_id=3)
    assert second["has_more"] is False
    assert [m["id"] for m in second["messages"]] == [2, 1]
    sql, params = fake_db.cur.executed[-1]
    assert "AND id < %s" in sql
    assert params == ("1:2", 3, 3)


def test_pg_send_self(monkeypatch, fake_db):
    monkeypatch.setenv("DIALOGS_BACKEND", "postgres")
    assert store.send(1, 1, "x") == {"ok": False, "error": "self"}
    assert fake_db.cur.executed == []
