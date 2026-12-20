# -*- coding: utf-8 -*-
"""Тесты блокирующего checkout пула counter-db без реальной БД."""
import psycopg2
import pytest
from psycopg2.pool import PoolError

from counter import db


class FakePool:
    """Пул с заранее заданной последовательностью ответов getconn()."""

    def __init__(self, results):
        self.results = results
        self.calls = 0

    def getconn(self):
        self.calls += 1
        index = min(self.calls - 1, len(self.results) - 1)
        result = self.results[index]
        if isinstance(result, Exception):
            raise result
        return result


def test_pool_uses_connect_and_statement_timeouts(monkeypatch):
    """Пул получает connect_timeout и statement_timeout из env-констант."""
    captured = {}

    class FakePool:
        def __init__(self, *args, **kwargs):
            captured["args"] = args
            captured["kwargs"] = kwargs

    monkeypatch.setattr(db, "_pool", None)
    monkeypatch.setattr(db, "ThreadedConnectionPool", FakePool)
    monkeypatch.setattr(db, "COUNTER_DB_CONNECT_TIMEOUT", 2)
    monkeypatch.setattr(db, "COUNTER_DB_STATEMENT_TIMEOUT_MS", 5000)

    pool = db._get_pool()

    assert isinstance(pool, FakePool)
    assert captured["kwargs"]["connect_timeout"] == 2
    assert captured["kwargs"]["options"] == "-c statement_timeout=5000"
    assert captured["kwargs"]["cursor_factory"] is not None


def test_checkout_waits_for_free_connection(monkeypatch):
    """Первый PoolError, затем свободное соединение — вернуть его."""
    sentinel = object()
    pool = FakePool([
        PoolError("connection pool exhausted"),
        sentinel,
    ])
    monkeypatch.setattr(db, "_get_pool", lambda: pool)
    monkeypatch.setattr(db, "COUNTER_DB_CHECKOUT_TIMEOUT", 1.0)
    monkeypatch.setattr(db, "COUNTER_DB_CHECKOUT_PAUSE", 0.01)
    sleeps = []
    monkeypatch.setattr(db.time, "sleep", sleeps.append)

    assert db.get_conn() is sentinel
    assert pool.calls == 2
    assert sleeps == [0.01]


def test_checkout_timeout_raises_after_deadline(monkeypatch):
    """Вечный PoolError: ждать до deadline и упасть CounterDBUnavailable."""
    pool = FakePool([PoolError("connection pool exhausted")])
    monkeypatch.setattr(db, "_get_pool", lambda: pool)
    monkeypatch.setattr(db, "COUNTER_DB_CHECKOUT_TIMEOUT", 0.05)
    monkeypatch.setattr(db, "COUNTER_DB_CHECKOUT_PAUSE", 0.01)
    clock = {"now": 0.0}
    monkeypatch.setattr(db.time, "monotonic", lambda: clock["now"])
    sleeps = []

    def fake_sleep(seconds):
        sleeps.append(seconds)
        clock["now"] += seconds

    monkeypatch.setattr(db.time, "sleep", fake_sleep)

    with pytest.raises(db.CounterDBUnavailable) as excinfo:
        db.get_conn()

    assert pool.calls >= 2
    assert len(sleeps) >= 1
    assert "пул" in str(excinfo.value).lower()


def test_psycopg2_error_raises_immediately(monkeypatch):
    """Ошибка psycopg2 не ретраится: сразу CounterDBUnavailable."""
    pool = FakePool([psycopg2.OperationalError("db is down")])
    monkeypatch.setattr(db, "_get_pool", lambda: pool)
    monkeypatch.setattr(db, "COUNTER_DB_CHECKOUT_TIMEOUT", 5.0)
    monkeypatch.setattr(db, "COUNTER_DB_CHECKOUT_PAUSE", 0.01)
    sleeps = []
    monkeypatch.setattr(db.time, "sleep", sleeps.append)

    with pytest.raises(db.CounterDBUnavailable):
        db.get_conn()

    assert pool.calls == 1
    assert sleeps == []
