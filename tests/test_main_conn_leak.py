# -*- coding: utf-8 -*-
"""Регрессия: читающие эндпоинты не текут соединениями при ошибке.

Фейковый get_db_connection отдаёт соединение, чей cursor.execute бросает
psycopg2.OperationalError (обрыв БД). Обработчик обязан вернуть соединение
в пул через put_db_connection и закрыть курсор, иначе после серии ошибок
пул исчерпается и откажет весь сервис.
"""
import psycopg2
import pytest
from fastapi.testclient import TestClient

import main


class FakeCursor:
    def __init__(self, error):
        self.error = error
        self.closed = False

    def execute(self, *args, **kwargs):
        raise self.error

    def fetchone(self):
        return None

    def fetchall(self):
        return []

    def close(self):
        self.closed = True


class FakeConn:
    """Соединение-фейк: все курсоры падают на execute."""

    def __init__(self, error):
        self.error = error
        self.cursors = []
        self.rolled_back = 0
        self.closed = 0

    def cursor(self):
        cursor = FakeCursor(self.error)
        self.cursors.append(cursor)
        return cursor

    def rollback(self):
        self.rolled_back += 1


@pytest.fixture
def leaked_conn(monkeypatch):
    """Подменить пул: вернуть фейковое соединение и запомнить возвраты."""
    conn = FakeConn(psycopg2.OperationalError("connection lost"))
    returned = []

    monkeypatch.setattr(main, "get_db_connection", lambda *a, **k: conn)
    monkeypatch.setattr(main, "put_db_connection", lambda c: returned.append(c))
    return conn, returned


def test_login_returns_connection_on_execute_error(leaked_conn):
    conn, returned = leaked_conn
    # raise_server_exceptions=False: OperationalError штатно превращается в 500.
    with TestClient(main.app, raise_server_exceptions=False) as client:
        r = client.post("/login", data={"username": "alice", "password": "x"})

    assert r.status_code == 500
    assert returned == [conn]
    assert len(conn.cursors) == 1
    assert conn.cursors[0].closed


def test_get_user_returns_connection_on_execute_error(leaked_conn):
    conn, returned = leaked_conn
    main.app.dependency_overrides[main.get_current_user] = lambda: "alice"
    try:
        with TestClient(main.app, raise_server_exceptions=False) as client:
            r = client.get("/user/get/1")
    finally:
        main.app.dependency_overrides.clear()

    assert r.status_code == 500
    assert returned == [conn]
    assert len(conn.cursors) == 1
    assert conn.cursors[0].closed
