# -*- coding: utf-8 -*-
"""Пул соединений counter-db — отдельной БД сервиса счётчиков.

Собственные переменные COUNTER_DB_*: с социальной БД сервис не делится
схемой и пулом. Инициализация ленивая (double-checked lock), чтобы импорт
модуля не требовал доступной БД.
"""
import logging
import os
import threading
import time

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
# Блокирующий checkout: сколько ждать свободное соединение при исчерпании
# пула и с какой паузой повторять getconn (Redis down → все чтения в БД).
COUNTER_DB_CHECKOUT_TIMEOUT = max(
    0.0, float(os.getenv("COUNTER_DB_CHECKOUT_TIMEOUT", "5.0")))
COUNTER_DB_CHECKOUT_PAUSE = max(
    0.001, float(os.getenv("COUNTER_DB_CHECKOUT_PAUSE", "0.02")))
# Таймауты защищают сервис от зависших соединений: connect_timeout ограничивает
# установку TCP/аутентификацию, statement_timeout — время SQL на стороне БД.
# HTTP-клиент производителя ограничен COUNTER_TIMEOUT=2 с и повторит команду,
# а statement_timeout не даёт запросу удерживать соединение пула бесконечно.
COUNTER_DB_CONNECT_TIMEOUT = max(
    1, int(os.getenv("COUNTER_DB_CONNECT_TIMEOUT", "2")))
COUNTER_DB_STATEMENT_TIMEOUT_MS = max(
    1, int(os.getenv("COUNTER_DB_STATEMENT_TIMEOUT_MS", "5000")))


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
                        connect_timeout=COUNTER_DB_CONNECT_TIMEOUT,
                        options=(
                            "-c statement_timeout="
                            f"{COUNTER_DB_STATEMENT_TIMEOUT_MS}"
                        ),
                        cursor_factory=psycopg2.extras.RealDictCursor,
                    )
                except (psycopg2.Error, PoolError) as exc:
                    raise CounterDBUnavailable(
                        "counter-db: не удалось создать пул соединений"
                    ) from exc
    return _pool


def get_conn():
    """Выдать соединение из пула, ожидая освобождения при исчерпании.

    ThreadedConnectionPool.getconn() не блокирует: при исчерпании пула
    выбрасывает PoolError. В деградации (Redis недоступен, все чтения идут
    в PostgreSQL) ждём свободное соединение до COUNTER_DB_CHECKOUT_TIMEOUT,
    не удерживая замков, — иначе запросы получают 503 при живом PostgreSQL.
    """
    pool = _get_pool()
    deadline = time.monotonic() + COUNTER_DB_CHECKOUT_TIMEOUT
    while True:
        try:
            return pool.getconn()
        except CounterDBUnavailable:
            raise
        except PoolError as exc:
            if "closed" in str(exc).lower():
                raise CounterDBUnavailable(
                    "counter-db: пул соединений закрыт") from exc
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise CounterDBUnavailable(
                    "counter-db: пул соединений исчерпан, свободное "
                    "соединение не появилось за "
                    f"{COUNTER_DB_CHECKOUT_TIMEOUT:g} с") from exc
            time.sleep(min(COUNTER_DB_CHECKOUT_PAUSE, remaining))
        except psycopg2.Error as exc:
            raise CounterDBUnavailable(
                "counter-db: соединение недоступно") from exc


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
