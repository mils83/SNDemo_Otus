# -*- coding: utf-8 -*-
"""Пул соединений counter-db — отдельной БД сервиса счётчиков.

Собственные переменные COUNTER_DB_*: с социальной БД сервис не делится
схемой и пулом. Инициализация ленивая (double-checked lock), чтобы импорт
модуля не требовал доступной БД.
"""
import logging
import os
import threading

import psycopg2
import psycopg2.extras
from psycopg2.pool import PoolError, ThreadedConnectionPool

logger = logging.getLogger("counter.db")

COUNTER_DB_HOST = os.getenv("COUNTER_DB_HOST", "localhost")
COUNTER_DB_PORT = os.getenv("COUNTER_DB_PORT", "5432")
COUNTER_DB_NAME = os.getenv("COUNTER_DB_NAME", "counters")
COUNTER_DB_USER = os.getenv("COUNTER_DB_USER", "counter")
# Лабораторные креды; в проде — секреты (см. ограничения дизайна).
COUNTER_DB_PASSWORD = os.getenv("COUNTER_DB_PASSWORD", "counter")

# Суммарный размер пулов по всем воркерам должен оставаться ниже
# max_connections PostgreSQL.
COUNTER_DB_POOL_MIN = int(os.getenv("COUNTER_DB_POOL_MIN", "1"))
COUNTER_DB_POOL_MAX = int(os.getenv("COUNTER_DB_POOL_MAX", "20"))


class CounterDBUnavailable(Exception):
    """counter-db недоступна: запись не выполнена, клиент повторит команду."""


_pool: ThreadedConnectionPool | None = None
_pool_lock = threading.Lock()


def _get_pool() -> ThreadedConnectionPool:
    global _pool
    # Быстрый путь без замка: после инициализации _pool только читается.
    if _pool is None:
        # Double-checked locking: при гонке двух первых потоков один пул
        # создаётся один раз, и все соединения возвращаются в него же.
        with _pool_lock:
            if _pool is None:
                try:
                    _pool = ThreadedConnectionPool(
                        COUNTER_DB_POOL_MIN,
                        COUNTER_DB_POOL_MAX,
                        host=COUNTER_DB_HOST,
                        port=COUNTER_DB_PORT,
                        dbname=COUNTER_DB_NAME,
                        user=COUNTER_DB_USER,
                        password=COUNTER_DB_PASSWORD,
                        cursor_factory=psycopg2.extras.RealDictCursor,
                    )
                except (psycopg2.Error, PoolError) as exc:
                    raise CounterDBUnavailable(
                        "counter-db: не удалось создать пул соединений"
                    ) from exc
    return _pool


def get_conn():
    """Выдать соединение из пула; ошибки пула заворачиваются в CounterDBUnavailable."""
    try:
        return _get_pool().getconn()
    except CounterDBUnavailable:
        raise
    except (psycopg2.Error, PoolError) as exc:
        raise CounterDBUnavailable("counter-db: соединение недоступно") from exc


def put_conn(conn) -> None:
    """Вернуть соединение в пул. Всегда вызывать вместо conn.close()."""
    if conn is None:
        return
    try:
        pool = _get_pool()
        if getattr(conn, "closed", 0):
            pool.putconn(conn, close=True)
        else:
            pool.putconn(conn)
    except CounterDBUnavailable:
        # Пул не создан (например, БД недоступна) — соединение просто закрываем.
        _close_quietly(conn)
    except (psycopg2.Error, PoolError):
        # Соединение не из этого пула, уже возвращено или битое — закрываем.
        _close_quietly(conn)


def _close_quietly(conn) -> None:
    try:
        conn.close()
    except Exception:  # noqa: BLE001 — закрытие best-effort, шум не нужен
        pass
