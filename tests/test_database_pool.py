# -*- coding: utf-8 -*-
"""Юнит-тесты пула соединений database.py (без сети и БД)."""
import logging
import threading
import time
import types

import psycopg2
import pytest
from psycopg2.pool import PoolError

import database


class FakePool:
    """Заглушка ThreadedConnectionPool: отдаёт очередь соединений и запоминает
    возвраты; close=True складывается в discard_calls (выброс битых)."""

    def __init__(self, name, connections=None):
        self.name = name
        self.connections = list(connections or [])
        self.get_calls = 0
        self.put_calls = []
        self.discard_calls = []

    def getconn(self):
        self.get_calls += 1
        if not self.connections:
            raise PoolError("connection pool exhausted")
        return self.connections.pop(0)

    def putconn(self, conn, close=False):
        if close:
            self.discard_calls.append(conn)
        else:
            self.put_calls.append(conn)


class FakeCursor:
    """Курсор фейкового соединения: пишет запросы в журнал, умеет падать."""

    def __init__(self, conn):
        self.conn = conn

    def execute(self, query):
        self.conn.queries.append(query)
        if self.conn.error is not None:
            raise self.conn.error

    def close(self):
        self.conn.closed_cursors += 1


class FakeConnection:
    """Соединение-фейк: error != None — бросается на execute("SELECT 1")."""

    def __init__(self, error=None, closed=0):
        self.error = error
        self.closed = closed
        self.queries = []
        self.closed_cursors = 0

    def cursor(self):
        return FakeCursor(self)


def test_get_pool_concurrent_init_creates_single_pool(monkeypatch):
    """Параллельный холодный старт: создан ровно один пул для всех потоков."""
    created = []
    created_lock = threading.Lock()
    start = threading.Barrier(8)
    results = []
    errors = []

    def factory(*args, **kwargs):
        pool = FakePool(f"pool-{len(created) + 1}")
        with created_lock:
            created.append(pool)
        # Немного замедляем создание, чтобы остальные потоки успели дойти до
        # _get_pool(). На корректном double-checked locking они ждут на замке,
        # поэтому замедление не делает тест вероятностным.
        time.sleep(0.05)
        return pool

    def worker():
        try:
            start.wait(timeout=5)
            results.append(database._get_pool())
        except BaseException as error:  # переносим ошибку потока в основной тест
            errors.append(error)

    monkeypatch.setattr(database, "_pool", None)
    monkeypatch.setattr(database, "ThreadedConnectionPool", factory)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10)

    assert errors == []
    assert all(not thread.is_alive() for thread in threads)
    assert len(created) == 1
    assert len(results) == 8
    assert all(result is created[0] for result in results)


def test_put_db_connection_master_returns_to_owner(monkeypatch):
    """Master-соединение возвращается в свой пул, а не в глобальный."""
    owner = FakePool("owner")
    global_pool = FakePool("global")
    global_calls = []

    def fake_get_pool():
        global_calls.append(True)
        return global_pool

    monkeypatch.setattr(database, "_get_pool", fake_get_pool)
    conn = types.SimpleNamespace(_pool_role="master", _owner_pool=owner)

    database.put_db_connection(conn)

    assert owner.put_calls == [conn]
    assert global_pool.put_calls == []
    assert global_calls == []


def test_put_db_connection_without_owner_falls_back_to_master(monkeypatch):
    """Соединение без _owner_pool (старое/непомеченное) уходит в мастер-пул."""
    global_pool = FakePool("global")
    monkeypatch.setattr(database, "_get_pool", lambda: global_pool)
    conn = types.SimpleNamespace()

    database.put_db_connection(conn)

    assert global_pool.put_calls == [conn]


def test_broken_conn_discarded_on_checkout(monkeypatch, caplog):
    """SELECT 1 упал на первом соединении: оно выброшено, выдано второе."""
    broken = FakeConnection(error=psycopg2.OperationalError(
        "server closed the connection unexpectedly"))
    healthy = FakeConnection()
    pool = FakePool("master", [broken, healthy])
    monkeypatch.setattr(database, "_get_pool", lambda: pool)

    with caplog.at_level(logging.WARNING, logger="database"):
        conn = database.get_db_connection(timeout=1.0)

    assert conn is healthy
    # Валидация выполнена на обоих соединениях.
    assert broken.queries == ["SELECT 1"]
    assert healthy.queries == ["SELECT 1"]
    # Битое выброшено через putconn(close=True), здоровое — не возвращалось.
    assert pool.discard_calls == [broken]
    assert pool.put_calls == []
    assert conn._owner_pool is pool
    assert "битое соединение master выброшено" in caplog.text


def test_closed_conn_not_returned_to_pool():
    """put_db_connection с conn.closed == 1 выбрасывает соединение, а не
    возвращает его в пул-владелец."""
    owner = FakePool("owner")
    conn = types.SimpleNamespace(closed=1, _owner_pool=owner)

    database.put_db_connection(conn)

    assert owner.discard_calls == [conn]
    assert owner.put_calls == []


def test_validation_retries_within_deadline(monkeypatch):
    """Все соединения битые: попытки ограничены deadline, ошибка — наружу."""
    class AlwaysBrokenPool(FakePool):
        def getconn(self):
            self.get_calls += 1
            return FakeConnection(error=psycopg2.OperationalError(
                "connection already closed"))

    pool = AlwaysBrokenPool("broken")
    monkeypatch.setattr(database, "_get_pool", lambda: pool)

    started = time.monotonic()
    with pytest.raises(psycopg2.OperationalError):
        database.get_db_connection(timeout=0.1)
    elapsed = time.monotonic() - started

    # Не бесконечный цикл: пауза 0.02 с при deadline 0.1 с даёт ~6 попыток.
    assert pool.get_calls >= 2
    assert pool.get_calls <= 10
    assert len(pool.discard_calls) == pool.get_calls
    assert pool.put_calls == []
    assert elapsed < 1.0


def test_replica_pool_unavailable_falls_back_to_master(monkeypatch):
    """Пул реплик не создался (psycopg2.Error) — чтение уходит на мастер."""
    master_conn = FakeConnection()
    master_pool = FakePool("master", [master_conn])

    def broken_replica_pool(*args, **kwargs):
        raise psycopg2.Error("replica is down")

    monkeypatch.setattr(database, "_get_pool", lambda: master_pool)
    monkeypatch.setattr(database, "ThreadedConnectionPool", broken_replica_pool)
    monkeypatch.setattr(database, "_replica_pools", [])
    monkeypatch.setattr(database, "_replicas_initialized", False)
    monkeypatch.setattr(database, "_replica_rr", None)
    monkeypatch.setattr(database, "_POOL_STATS", {"master": 0, "replicas": 0})

    conn = database.get_db_connection("replica", timeout=1.0)

    assert conn is master_conn
    assert master_conn.queries == ["SELECT 1"]
    assert conn._pool_role == "master"
    assert conn._owner_pool is master_pool
    assert database._POOL_STATS == {"master": 1, "replicas": 0}
