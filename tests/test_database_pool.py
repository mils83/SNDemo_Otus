# -*- coding: utf-8 -*-
"""Юнит-тесты пула соединений database.py (без сети и БД)."""
import threading
import time
import types

import database


class FakePool:
    """Заглушка ThreadedConnectionPool: запоминает возвращённые соединения."""

    def __init__(self, name):
        self.name = name
        self.put_calls = []

    def putconn(self, conn):
        self.put_calls.append(conn)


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
