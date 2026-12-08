# -*- coding: utf-8 -*-
"""Слой хранения диалогов: выбор бэкенда (SQL/Citus или Tarantool).

`DIALOGS_BACKEND=tarantool` (по умолчанию) — вызовы Lua-UDF через коннектор,
никаких прямых операций со space'ами. `DIALOGS_BACKEND=postgres` — прежний
SQL-путь к распределённой `messages` (single-shard запросы Citus).

Соединение с Tarantool — на поток (threading.local): обработчики FastAPI
синхронные и живут в threadpool, общий коннектор сериализовал бы запросы.
Ошибки брокера/сети поднимаются как BackendUnavailable → HTTP 503.
"""
import logging
import os
import threading

import tarantool
from prometheus_client import Counter, Histogram

import dialogs
from database import get_db_connection, put_db_connection

logger = logging.getLogger("dialog_store")

DIALOG_REQUESTS = Counter(
    "dialog_requests_total", "Запросы диалогов", ["op", "backend", "status"])
DIALOG_LATENCY = Histogram(
    "dialog_request_seconds", "Время запросов диалогов", ["op", "backend"])


class BackendUnavailable(Exception):
    """Хранилище диалогов недоступно (сеть/брокер/сервер)."""


def backend() -> str:
    value = os.getenv("DIALOGS_BACKEND", "tarantool").strip().lower()
    if value not in ("postgres", "tarantool"):
        raise ValueError(
            f"DIALOGS_BACKEND={value!r}: ожидается 'postgres' или 'tarantool'")
    return value


# --- Tarantool --------------------------------------------------------------

_local = threading.local()

TARANTOOL_HOST = os.getenv("TARANTOOL_HOST", "localhost")
TARANTOOL_PORT = int(os.getenv("TARANTOOL_PORT", "3301"))
TARANTOOL_USER = os.getenv("TARANTOOL_USER", "dialog")
TARANTOOL_PASSWORD = os.getenv("TARANTOOL_PASSWORD", "dialog")
# Без таймаутов зависший сервер держал бы поток FastAPI неограниченно.
TARANTOOL_CONNECT_TIMEOUT = float(os.getenv("TARANTOOL_CONNECT_TIMEOUT", "3"))
TARANTOOL_SOCKET_TIMEOUT = float(os.getenv("TARANTOOL_SOCKET_TIMEOUT", "5"))


def _is_closed(conn) -> bool:
    value = getattr(conn, "is_closed", None)
    return bool(value()) if callable(value) else bool(value)


def _tt():
    """Соединение текущего потока (лениво, с пересозданием после сбоя)."""
    conn = getattr(_local, "conn", None)
    if conn is not None and not _is_closed(conn):
        return conn
    # Connection, а не удобный connect(): только он принимает таймауты.
    conn = tarantool.Connection(
        host=TARANTOOL_HOST, port=TARANTOOL_PORT,
        user=TARANTOOL_USER, password=TARANTOOL_PASSWORD,
        connection_timeout=TARANTOOL_CONNECT_TIMEOUT,
        socket_timeout=TARANTOOL_SOCKET_TIMEOUT,
    )
    _local.conn = conn
    return conn


def _reset_tt() -> None:
    conn = getattr(_local, "conn", None)
    if conn is not None:
        try:
            conn.close()
        except Exception:
            pass
    _local.conn = None


def _tt_call(name: str, args: tuple):
    """Вызов UDF; возвращает список возвращённых значений (Response.data).

    503 (BackendUnavailable) — только для сетевых ошибок/таймаутов; ошибки
    UDF/прав/данных — 500, соединение при этом не рвём."""
    try:
        response = _tt().call(name, args)
        data = getattr(response, "data", None)
        if data is None:
            data = response.body or []
        return data
    except (tarantool.error.NetworkError, OSError) as exc:
        logger.warning("tarantool %s недоступен: %s", name, exc)
        _reset_tt()
        raise BackendUnavailable(str(exc)) from exc
    except tarantool.error.Error as exc:
        logger.error("tarantool %s: ошибка выполнения: %s", name, exc)
        raise RuntimeError(f"dialog UDF {name}: {exc}") from exc


def _payload(result) -> dict:
    if isinstance(result, (list, tuple)) and result:
        return result[0] or {}
    return result or {}


# --- PostgreSQL/Citus baseline ----------------------------------------------

def _pg_send(sender_id: int, recipient_id: int, text: str) -> str:
    if sender_id == recipient_id:
        return "self"
    conn = get_db_connection()
    cursor = conn.cursor()
    try:
        cursor.execute(
            "INSERT INTO messages (dialog_id, sender_id, recipient_id, text) "
            "VALUES (%s, %s, %s, %s)",
            (dialogs.dialog_id(sender_id, recipient_id), sender_id, recipient_id, text),
        )
        conn.commit()
        return "ok"
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()
        put_db_connection(conn)


def _pg_list(a: int, b: int) -> list:
    conn = get_db_connection()
    cursor = conn.cursor()
    try:
        cursor.execute(
            "SELECT sender_id, recipient_id, text FROM messages "
            "WHERE dialog_id = %s ORDER BY id",
            (dialogs.dialog_id(a, b),),
        )
        rows = cursor.fetchall()
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()
        put_db_connection(conn)
    return [{"from": str(r["sender_id"]), "to": str(r["recipient_id"]), "text": r["text"]}
            for r in rows]


# --- Публичный интерфейс ----------------------------------------------------

def send(sender_id: int, recipient_id: int, text: str) -> str:
    """Отправить сообщение. Возвращает 'ok' или 'self'; ошибки — исключением."""
    b = backend()
    with DIALOG_LATENCY.labels(op="send", backend=b).time():
        try:
            if b == "postgres":
                outcome = _pg_send(sender_id, recipient_id, text)
            else:
                payload = _payload(_tt_call(
                    "dialog_send", (sender_id, recipient_id, text)))
                if payload.get("ok"):
                    outcome = "ok"
                elif payload.get("error") == "self":
                    outcome = "self"
                else:
                    outcome = "error"
                    logger.error("dialog_send вернул %s", payload)
        except BackendUnavailable:
            DIALOG_REQUESTS.labels(op="send", backend=b, status="unavailable").inc()
            raise
        DIALOG_REQUESTS.labels(op="send", backend=b, status=outcome).inc()
        return outcome


def list_messages(a: int, b: int) -> list:
    """Сообщения диалога хронологически, в API-формате (from/to строками)."""
    bk = backend()
    with DIALOG_LATENCY.labels(op="list", backend=bk).time():
        try:
            if bk == "postgres":
                rows = _pg_list(a, b)
            else:
                payload = _tt_call("dialog_list", (a, b))
                raw = payload[0] if isinstance(payload, (list, tuple)) and payload else []
                rows = [{"from": r["from"], "to": r["to"], "text": r["text"]}
                        for r in raw]
        except BackendUnavailable:
            DIALOG_REQUESTS.labels(op="list", backend=bk, status="unavailable").inc()
            raise
        DIALOG_REQUESTS.labels(op="list", backend=bk, status="ok").inc()
        return rows
