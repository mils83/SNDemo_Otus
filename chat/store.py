# -*- coding: utf-8 -*-
"""Слой хранения чат-сервиса: выбор бэкенда и шардирование по dialog_id.

`DIALOGS_BACKEND=tarantool` (по умолчанию) — вызовы Lua-UDF на узле,
выбранном `shard_index(dialog_id)`. Узлы задаются `TARANTOOL_NODES`
(«host:port» через запятую), вне Docker — один `localhost:3301`.
`DIALOGS_BACKEND=postgres` — прежний SQL-путь к распределённой `messages`
(single-shard запросы Citus): диалог целиком лежит на одном шарде.

Соединение с Tarantool — на поток и на узел (threading.local + dict):
обработчики FastAPI синхронные и живут в threadpool, общий коннектор
сериализовал бы запросы. Ошибки сети/брокера поднимаются как
BackendUnavailable → HTTP 503.
"""
import hashlib
import logging
import os
import threading

import tarantool
from prometheus_client import Counter, Histogram

import dialogs
from database import get_db_connection, put_db_connection

logger = logging.getLogger("chat.store")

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


# --- Узлы и шардирование ----------------------------------------------------

DEFAULT_NODE = "localhost:3301"


def _parse_nodes(raw: str) -> list:
    """'host:port,host:port' -> ['host:port', ...]; битый адрес — ValueError."""
    nodes = []
    for part in (raw or "").split(","):
        part = part.strip()
        if not part:
            continue
        host, sep, port = part.rpartition(":")
        if not sep or not host or not port.isdigit():
            raise ValueError(
                f"TARANTOOL_NODES: ожидается 'host:port', получено {part!r}")
        nodes.append(f"{host}:{int(port)}")
    return nodes or [DEFAULT_NODE]


NODES = _parse_nodes(os.getenv("TARANTOOL_NODES", DEFAULT_NODE))


def shard_index(dialog_id: str) -> int:
    """Индекс узла диалога: md5, а не встроенный hash (тот рандомизирован)."""
    digest = hashlib.md5(dialog_id.encode()).hexdigest()
    return int(digest[:8], 16) % len(NODES)


# --- Tarantool --------------------------------------------------------------

_local = threading.local()

TARANTOOL_USER = os.getenv("TARANTOOL_USER", "dialog")
TARANTOOL_PASSWORD = os.getenv("TARANTOOL_PASSWORD", "dialog")
# Без таймаутов зависший сервер держал бы поток FastAPI неограниченно.
TARANTOOL_CONNECT_TIMEOUT = float(os.getenv("TARANTOOL_CONNECT_TIMEOUT", "3"))
TARANTOOL_SOCKET_TIMEOUT = float(os.getenv("TARANTOOL_SOCKET_TIMEOUT", "5"))


def _is_closed(conn) -> bool:
    value = getattr(conn, "is_closed", None)
    return bool(value()) if callable(value) else bool(value)


def _node_addr(node_index: int) -> tuple:
    if not 0 <= node_index < len(NODES):
        raise ValueError(
            f"узел {node_index} вне диапазона 0..{len(NODES) - 1}")
    host, _, port = NODES[node_index].rpartition(":")
    return host, int(port)


def _tt(node_index: int):
    """Соединение текущего потока с узлом (лениво, с пересозданием после сбоя)."""
    conns = getattr(_local, "conns", None)
    if conns is None:
        conns = _local.conns = {}
    conn = conns.get(node_index)
    if conn is not None and not _is_closed(conn):
        return conn
    host, port = _node_addr(node_index)
    # Connection, а не удобный connect(): только он принимает таймауты.
    conn = tarantool.Connection(
        host=host, port=port,
        user=TARANTOOL_USER, password=TARANTOOL_PASSWORD,
        connection_timeout=TARANTOOL_CONNECT_TIMEOUT,
        socket_timeout=TARANTOOL_SOCKET_TIMEOUT,
    )
    conns[node_index] = conn
    return conn


def _reset_tt(node_index: int) -> None:
    conns = getattr(_local, "conns", None)
    conn = conns.get(node_index) if conns else None
    if conn is not None:
        try:
            conn.close()
        except Exception:
            pass
        del conns[node_index]


def _tt_call(node_index: int, name: str, args: tuple):
    """Вызов UDF на узле; возвращает список возвращённых значений (Response.data).

    503 (BackendUnavailable) — только для сетевых ошибок/таймаутов; ошибки
    UDF/прав/данных — 500, соединение при этом не рвём."""
    try:
        response = _tt(node_index).call(name, args)
        data = getattr(response, "data", None)
        if data is None:
            data = response.body or []
        return data
    except (tarantool.error.NetworkError, OSError) as exc:
        logger.warning("tarantool %s@%s недоступен: %s",
                       name, NODES[node_index], exc)
        _reset_tt(node_index)
        raise BackendUnavailable(str(exc)) from exc
    except tarantool.error.Error as exc:
        logger.error("tarantool %s@%s: ошибка выполнения: %s",
                     name, NODES[node_index], exc)
        raise RuntimeError(f"dialog UDF {name}: {exc}") from exc


def _payload(result) -> dict:
    if isinstance(result, (list, tuple)) and result:
        return result[0] or {}
    return result or {}


# --- PostgreSQL/Citus baseline ----------------------------------------------

def _as_epoch(value) -> float:
    """created_at из psycopg2: datetime (RETURNING) или Decimal (extract)."""
    timestamp = getattr(value, "timestamp", None)
    if callable(timestamp):
        return timestamp()
    return float(value)


def _pg_send(sender_id: int, recipient_id: int, text: str) -> dict:
    conn = get_db_connection()
    cursor = conn.cursor()
    try:
        cursor.execute(
            "INSERT INTO messages (dialog_id, sender_id, recipient_id, text) "
            "VALUES (%s, %s, %s, %s) RETURNING id, created_at",
            (dialogs.dialog_id(sender_id, recipient_id), sender_id, recipient_id, text),
        )
        row = cursor.fetchone()
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()
        put_db_connection(conn)
    return {"ok": True, "id": int(row["id"]),
            "created_at": _as_epoch(row["created_at"])}


def _pg_list(a: int, b: int, limit: int, before_id) -> dict:
    columns = ("SELECT id, sender_id, recipient_id, text, "
               "extract(epoch from created_at) AS created_at FROM messages ")
    if before_id is None:
        sql = columns + "WHERE dialog_id = %s ORDER BY id DESC LIMIT %s"
        params = (dialogs.dialog_id(a, b), limit + 1)
    else:
        sql = columns + ("WHERE dialog_id = %s AND id < %s "
                         "ORDER BY id DESC LIMIT %s")
        params = (dialogs.dialog_id(a, b), before_id, limit + 1)
    conn = get_db_connection()
    cursor = conn.cursor()
    try:
        cursor.execute(sql, params)
        rows = cursor.fetchall()
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()
        put_db_connection(conn)
    has_more = len(rows) > limit
    messages = [{
        "id": int(r["id"]),
        "from": str(r["sender_id"]),
        "to": str(r["recipient_id"]),
        "text": r["text"],
        "created_at": _as_epoch(r["created_at"]),
    } for r in rows[:limit]]
    return {"messages": messages, "has_more": has_more}


# --- Публичный интерфейс ----------------------------------------------------

def send(sender_id: int, recipient_id: int, text: str) -> dict:
    """Отправить сообщение: {"ok": True, "id", "created_at"} или {"ok": False}."""
    b = backend()
    with DIALOG_LATENCY.labels(op="send", backend=b).time():
        try:
            if sender_id == recipient_id:
                result = {"ok": False, "error": "self"}
            elif b == "postgres":
                result = _pg_send(sender_id, recipient_id, text)
            else:
                result = _tt_send(sender_id, recipient_id, text)
        except BackendUnavailable:
            DIALOG_REQUESTS.labels(op="send", backend=b, status="unavailable").inc()
            raise
        status = "ok" if result.get("ok") else result.get("error", "error")
        DIALOG_REQUESTS.labels(op="send", backend=b, status=status).inc()
        return result


def _tt_send(sender_id: int, recipient_id: int, text: str) -> dict:
    dialog = dialogs.dialog_id(sender_id, recipient_id)
    payload = _payload(_tt_call(
        shard_index(dialog), "dialog_send", (sender_id, recipient_id, text)))
    if payload.get("ok"):
        return {"ok": True, "id": int(payload["id"]),
                "created_at": float(payload["created_at"])}
    if payload.get("error") == "self":
        return {"ok": False, "error": "self"}
    logger.error("dialog_send вернул %s", payload)
    raise RuntimeError(f"dialog_send: неожиданный ответ {payload!r}")


# --- Read state, unread и outbox --------------------------------------------

def _require_tarantool() -> None:
    """Счётчики unread живут только в Tarantool; postgres — baseline прошлого ДЗ."""
    if backend() != "tarantool":
        raise RuntimeError("counter integration requires tarantool")


def mark_read(a: int, b: int, last_read_id: int | None = None) -> dict:
    """Отметить прочитанное в диалоге a-b.

    Возвращает {"ok": True, "marked", "last_read_id", "outbox_id"} или
    {"ok": False, "error": "not_in_dialog"}; сеть — BackendUnavailable.
    """
    _require_tarantool()
    dialog = dialogs.dialog_id(a, b)
    payload = _payload(_tt_call(
        shard_index(dialog), "dialog_mark_read", (a, b, last_read_id)))
    if not payload.get("ok"):
        return {"ok": False, "error": payload.get("error", "error")}
    outbox_id = payload.get("outbox_id")
    return {
        "ok": True,
        "marked": int(payload.get("marked", 0)),
        "last_read_id": int(payload.get("last_read_id", 0)),
        "outbox_id": int(outbox_id) if outbox_id is not None else None,
    }


def actual_unread(a: int, b: int) -> int:
    """Фактическое число непрочитанных в диалоге a-b (fallback/reconciliation)."""
    _require_tarantool()
    dialog = dialogs.dialog_id(a, b)
    payload = _payload(_tt_call(
        shard_index(dialog), "dialog_unread", (a, b)))
    return int(payload.get("unread", 0))


def actual_unread_all(user_id: int) -> dict:
    """Фактический unread по всем диалогам пользователя.

    Диалоги шардированы, поэтому спрашиваем каждый узел и сливаем списки;
    total считаем по уже слитым значениям.
    """
    _require_tarantool()
    by_dialog = {}
    for node_index in range(len(NODES)):
        payload = _payload(
            _tt_call(node_index, "dialog_unread_all", (user_id,)))
        for entry in payload.get("dialogs") or []:
            dialog = str(entry["dialog_id"])
            by_dialog[dialog] = {
                "dialog_id": dialog,
                "peer_id": int(entry["peer_id"]),
                "unread": int(entry["unread"]),
                "last_read_id": int(entry["last_read_id"]),
            }
    items = [by_dialog[key] for key in sorted(by_dialog)]
    return {"dialogs": items,
            "total": sum(item["unread"] for item in items)}


def outbox_pending(node_index: int, limit: int = 50) -> list:
    """Pending-строки outbox узла, готовые к отправке (next_attempt_at <= now)."""
    _require_tarantool()
    data = _tt_call(node_index, "counter_outbox_pending", (limit,))
    rows = data[0] if isinstance(data, (list, tuple)) and data else []
    result = []
    for row in rows or []:
        result.append({
            "id": int(row["id"]),
            "event_key": row["event_key"],
            "payload": row["payload"],
            "status": row["status"],
            "attempts": int(row["attempts"]),
            "next_attempt_at": int(row["next_attempt_at"]),
            "last_error": row.get("last_error", ""),
            "created_at": int(row["created_at"]),
        })
    return result


def outbox_pending_count(node_index: int) -> int:
    """Число всех pending-строк узла (включая отложенные retry)."""
    _require_tarantool()
    payload = _payload(
        _tt_call(node_index, "counter_outbox_pending_count", ()))
    return int(payload.get("count", 0))


def outbox_mark(node_index: int, row_id: int, status: str, attempts: int,
                next_attempt_at: int, last_error: str = "") -> None:
    """Обновить статус/попытки/next_attempt_at/last_error строки outbox."""
    _require_tarantool()
    payload = _payload(_tt_call(
        node_index, "counter_outbox_mark",
        (row_id, status, attempts, next_attempt_at, last_error)))
    if not payload.get("ok"):
        logger.warning("counter_outbox_mark(%s): %s",
                       row_id, payload.get("error"))


def list_messages(a: int, b: int, limit: int = 50,
                  before_id: int | None = None) -> dict:
    """Страница диалога newest-first: {"messages": [...], "has_more": bool}.

    Tarantool-ветка — курсорная выборка через REQ-скан индекса от новых плюс
    фильтр id < before_id: глубокая страница стоит O(offset), а полный старый
    list (фасад листает все страницы) — O(n^2) по сообщениям диалога. Seek
    невозможен без схемных изменений: в memtx нет descending-индекса по
    (dialog_id, id); продакшн-путь — такой индекс или vshard.
    """
    bk = backend()
    with DIALOG_LATENCY.labels(op="list", backend=bk).time():
        try:
            if bk == "postgres":
                result = _pg_list(a, b, limit, before_id)
            else:
                result = _tt_list(a, b, limit, before_id)
        except BackendUnavailable:
            DIALOG_REQUESTS.labels(op="list", backend=bk, status="unavailable").inc()
            raise
        DIALOG_REQUESTS.labels(op="list", backend=bk, status="ok").inc()
        return result


def _tt_list(a: int, b: int, limit: int, before_id) -> dict:
    dialog = dialogs.dialog_id(a, b)
    data = _tt_call(shard_index(dialog), "dialog_list",
                    (a, b, limit + 1, before_id))
    rows = data[0] if isinstance(data, (list, tuple)) and data else []
    rows = rows or []
    # Нормализуем типы как в _tt_send: UDF возвращает числа, но контракт v1
    # фиксирует id как int, created_at как float.
    messages = []
    for row in rows[:limit]:
        message = dict(row)
        message["id"] = int(message["id"])
        message["created_at"] = float(message["created_at"])
        messages.append(message)
    return {"messages": messages, "has_more": len(rows) > limit}


def call_on_node(node_index: int, name: str, args: tuple) -> dict:
    """Вызвать UDF на конкретном узле (verify/migrate) и вернуть payload.

    Например: `call_on_node(0, "dialog_count", ())["count"]`.
    """
    return _payload(_tt_call(node_index, name, args))
