# -*- coding: utf-8 -*-
"""Слой хранения счётчиков: PostgreSQL (истина) + Redis (кэш чтений).

Доменной логики нет: счётчик — пара (namespace, key) и целое значение.
Гарантия — at-least-once + идемпотентность по idempotency_key; exactly-once
и strong consistency не заявляются.

Все ключи нормализуются (namespace — валидация, key — lower) до SQL и до
_payload_hash, поэтому User42 и user42 — одна и та же команда/счётчик.
"""
import hashlib
import json
import logging
import re
from contextlib import contextmanager

import psycopg2
from psycopg2.extras import Json
from psycopg2.pool import PoolError

from . import cache, db
from .db import CounterDBUnavailable

logger = logging.getLogger("counter.store")

_KEY_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,200}$")
_NAMESPACE_RE = re.compile(r"^[a-z][a-z0-9_.-]{0,63}$")
_PREFIX_RE = re.compile(r"^[A-Za-z0-9_.:-]{0,200}$")

_MAX_DELTA = 1_000_000_000
_MAX_LIMIT = 1000
_BIGINT_MIN = -(2 ** 63)
_BIGINT_MAX = 2 ** 63 - 1

# Захват idempotency_key: при конфликте PostgreSQL дожидается завершения
# конкурирующей транзакции и только потом возвращает пустой результат.
_INSERT_COMMAND = """
    INSERT INTO counter_commands (idempotency_key, payload_hash, payload)
    VALUES (%s, %s, %s)
    ON CONFLICT (idempotency_key) DO NOTHING
    RETURNING idempotency_key
"""

_SELECT_COMMAND = """
    SELECT payload_hash, response
    FROM counter_commands
    WHERE idempotency_key = %s
"""

_SAVE_COMMAND_RESPONSE = """
    UPDATE counter_commands
    SET response = %s, completed_at = now()
    WHERE idempotency_key = %s
"""

# Инкремент/декремент: отсутствующий счётчик стартует с 0 (EXCLUDED.value),
# существующий — value + delta и version + 1.
_UPSERT_COUNTER = """
    INSERT INTO counters (namespace, key, value, version)
    VALUES (%s, %s, %s, 1)
    ON CONFLICT (namespace, key) DO UPDATE
    SET value = counters.value + EXCLUDED.value,
        version = counters.version + 1,
        updated_at = now()
    RETURNING value, version
"""

_SELECT_COUNTER = """
    SELECT value, version
    FROM counters
    WHERE namespace = %s AND key = %s
"""

_SELECT_COUNTER_FOR_UPDATE = _SELECT_COUNTER + " FOR UPDATE"

_INSERT_COUNTER = """
    INSERT INTO counters (namespace, key, value, version)
    VALUES (%s, %s, %s, 1)
    ON CONFLICT (namespace, key) DO NOTHING
    RETURNING value, version
"""

_UPDATE_COUNTER = """
    UPDATE counters
    SET value = %s, version = version + 1, updated_at = now()
    WHERE namespace = %s AND key = %s
    RETURNING value, version
"""

# Чтение пачки одним SQL; пустой список сюда не передаётся.
_SELECT_MANY = """
    SELECT key, value, version
    FROM counters
    WHERE namespace = %s AND key = ANY(%s)
"""

# Листинг по prefix — литеральное сравнение, не LIKE: `_` и `%` в ключах
# не должны становиться wildcard.
_LIST_COUNTERS = """
    SELECT key, value, version
    FROM counters
    WHERE namespace = %s AND left(key, char_length(%s)) = %s
    ORDER BY key
    LIMIT %s
"""


class IdempotencyConflict(Exception):
    """idempotency_key уже использован с другим телом команды (HTTP 409)."""

    def __init__(self, idempotency_key: str):
        self.idempotency_key = idempotency_key
        super().__init__(
            "idempotency_key уже использован с другим телом команды"
        )


class VersionConflict(Exception):
    """expected_version не совпал с текущей версией счётчика (HTTP 409)."""

    def __init__(self, current: dict):
        self.current = current
        super().__init__(
            f"version conflict: текущая версия {current.get('version')}"
        )


def normalize_key(raw: str) -> str:
    """Проверить key и привести к канонической нижней форме."""
    if not isinstance(raw, str) or not _KEY_RE.fullmatch(raw):
        raise ValueError(
            "key: ожидается 1..200 символов из [A-Za-z0-9_.:-]"
        )
    return raw.lower()


def normalize_namespace(raw: str) -> str:
    """namespace — только нижний регистр, 1..64 символа."""
    if not isinstance(raw, str) or not _NAMESPACE_RE.fullmatch(raw):
        raise ValueError(
            "namespace: ожидается ^[a-z][a-z0-9_.-]{0,63}$"
        )
    return raw


def _normalize_prefix(raw) -> str:
    """prefix может быть пустым (листинг всего namespace)."""
    if raw is None:
        return ""
    if not isinstance(raw, str) or not _PREFIX_RE.fullmatch(raw):
        raise ValueError(
            "prefix: ожидается до 200 символов из [A-Za-z0-9_.:-]"
        )
    return raw.lower()


def _validate_delta(delta) -> int:
    if isinstance(delta, bool) or not isinstance(delta, int):
        raise ValueError("delta: ожидается целое число")
    if not -_MAX_DELTA <= delta <= _MAX_DELTA:
        raise ValueError(
            f"delta: допустимый диапазон -{_MAX_DELTA}..{_MAX_DELTA}"
        )
    return delta


def _validate_value(value) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("value: ожидается целое число")
    if not _BIGINT_MIN <= value <= _BIGINT_MAX:
        raise ValueError("value: выходит за диапазон bigint")
    return value


def _validate_idempotency_key(raw) -> str:
    # Ключ opaque и регистрозависимый: не lower и не strip.
    if not isinstance(raw, str) or not 1 <= len(raw) <= 128:
        raise ValueError("idempotency_key: ожидается строка 1..128 символов")
    return raw


def _validate_limit(limit) -> int:
    if isinstance(limit, bool) or not isinstance(limit, int):
        raise ValueError("limit: ожидается целое число")
    if limit < 1:
        raise ValueError("limit: должен быть не меньше 1")
    return min(limit, _MAX_LIMIT)


def _canonicalize_operations(operations) -> list:
    if not isinstance(operations, list) or not operations:
        raise ValueError("operations: ожидается непустой список")
    canonical = []
    for operation in operations:
        if not isinstance(operation, dict):
            raise ValueError("operation: ожидается объект")
        try:
            namespace = normalize_namespace(operation["namespace"])
            key = normalize_key(operation["key"])
            delta = _validate_delta(operation["delta"])
        except KeyError as exc:
            raise ValueError(
                f"operation: отсутствует поле {exc.args[0]}"
            ) from None
        canonical.append(
            {"namespace": namespace, "key": key, "delta": delta}
        )
    return canonical


def _canonicalize_payload(payload):
    """Канонизировать namespace/key внутри payload до вычисления хэша.

    Тест и контракт фиксируют: User42 и user42 в повторной команде — одно
    и то же тело. Затрагиваем только операции и верхнеуровневые поля
    (payload set_value).
    """
    if not isinstance(payload, dict):
        return payload
    canonical = dict(payload)
    if "namespace" in canonical:
        canonical["namespace"] = normalize_namespace(canonical["namespace"])
    if "key" in canonical:
        canonical["key"] = normalize_key(canonical["key"])
    if isinstance(canonical.get("operations"), list):
        canonical["operations"] = _canonicalize_operations(
            canonical["operations"]
        )
    return canonical


def _payload_hash(payload) -> str:
    canonical = json.dumps(
        _canonicalize_payload(payload),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _counter(namespace: str, key: str, value, version, exists: bool = True) -> dict:
    return {
        "namespace": namespace,
        "key": key,
        "value": int(value),
        "version": int(version),
        "exists": exists,
    }


@contextmanager
def _db_connection():
    """Соединение из counter-пула с переводом psycopg2-ошибок в CounterDBUnavailable."""
    try:
        conn = db.get_conn()
    except CounterDBUnavailable:
        raise
    except (psycopg2.Error, PoolError) as exc:
        raise CounterDBUnavailable("counter-db: соединение недоступно") from exc
    try:
        yield conn
    except psycopg2.Error as exc:
        # Транзакция могла остаться в aborted-состоянии: не возвращаем такое
        # соединение в пул без rollback.
        try:
            conn.rollback()
        except psycopg2.Error:
            pass
        raise CounterDBUnavailable("counter-db: ошибка запроса") from exc
    finally:
        db.put_conn(conn)


def _read_command_results(cur, idempotency_key: str, payload_hash: str) -> list:
    """Повтор команды: вернуть сохранённый ответ или 409 при другом теле."""
    cur.execute(_SELECT_COMMAND, (idempotency_key,))
    row = cur.fetchone()
    if row is None or row["payload_hash"] != payload_hash:
        # Строки нет — конкурент откатился; INSERT прошёл бы. Другой hash —
        # ключ переиспользован с другим телом. В обоих случаях это 409.
        raise IdempotencyConflict(idempotency_key)
    response = row["response"]
    if not isinstance(response, dict) or "results" not in response:
        # Коммит с пустым response невозможен при нашем алгоритме; защищаемся
        # от ручной порчи журнала.
        raise IdempotencyConflict(idempotency_key)
    return response["results"]


def _read_command_counter(cur, idempotency_key: str, payload_hash: str) -> dict:
    cur.execute(_SELECT_COMMAND, (idempotency_key,))
    row = cur.fetchone()
    if row is None or row["payload_hash"] != payload_hash:
        raise IdempotencyConflict(idempotency_key)
    response = row["response"]
    if not isinstance(response, dict) or "value" not in response:
        raise IdempotencyConflict(idempotency_key)
    return response


def _cache_results(results: list) -> None:
    """После коммита обновить кэш; ошибки Redis уже поглощены cache-модулем."""
    if not results:
        return
    try:
        # Все результаты одной команды — один pipeline.
        grouped = {}
        for item in results:
            grouped.setdefault(item["namespace"], []).append(
                (item["key"], item["value"], item["version"])
            )
        for namespace, items in grouped.items():
            cache.set_many(namespace, items)
    except Exception:  # noqa: BLE001 — кэш не должен ломать успешную запись
        logger.warning("не удалось обновить кэш после записи", exc_info=True)


def apply(operations: list, idempotency_key: str) -> dict:
    """Применить batch инкрементов/декрементов атомарно и идемпотентно."""
    idempotency_key = _validate_idempotency_key(idempotency_key)
    canonical_ops = _canonicalize_operations(operations)
    payload = {"operations": canonical_ops}
    payload_hash = _payload_hash(payload)

    with _db_connection() as conn:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    _INSERT_COMMAND,
                    (idempotency_key, payload_hash, Json(payload)),
                )
                if cur.fetchone() is None:
                    results = _read_command_results(
                        cur, idempotency_key, payload_hash
                    )
                    duplicate = True
                else:
                    results = []
                    for operation in canonical_ops:
                        cur.execute(
                            _UPSERT_COUNTER,
                            (
                                operation["namespace"],
                                operation["key"],
                                operation["delta"],
                            ),
                        )
                        row = cur.fetchone()
                        results.append(
                            _counter(
                                operation["namespace"],
                                operation["key"],
                                row["value"],
                                row["version"],
                            )
                        )
                    cur.execute(
                        _SAVE_COMMAND_RESPONSE,
                        (Json({"results": results}), idempotency_key),
                    )
                    duplicate = False

    # Повтор команды не должен перезаписывать кэш сохранённым старым ответом:
    # если счётчик уже изменился более новыми командами, а ключ кэша успел
    # истечь/эвиктиться, versioned-Lua впишет stale-значение как в пустой ключ.
    if not duplicate:
        _cache_results(results)
    return {"results": results, "duplicate": duplicate}


def _set_value_locked(cur, namespace, key, value, expected_version) -> dict:
    """CAS-установка значения под блокировкой строки.

    Отсутствующий счётчик считается версией 0. При expected_version не 0/None
    и отсутствующей строке — VersionConflict(current).
    """
    cur.execute(_SELECT_COUNTER_FOR_UPDATE, (namespace, key))
    row = cur.fetchone()

    if row is None:
        current = _counter(namespace, key, 0, 0, exists=False)
        if expected_version not in (None, 0):
            raise VersionConflict(current)
        cur.execute(_INSERT_COUNTER, (namespace, key, value))
        row = cur.fetchone()
        if row is None:
            # Конкурент вставил строку между SELECT и INSERT: перечитываем
            # под FOR UPDATE и применяем CAS уже к существующей версии.
            cur.execute(_SELECT_COUNTER_FOR_UPDATE, (namespace, key))
            row = cur.fetchone()
            current = _counter(
                namespace, key, row["value"], row["version"], exists=True
            )
            if expected_version is not None and expected_version != row["version"]:
                raise VersionConflict(current)
            cur.execute(_UPDATE_COUNTER, (value, namespace, key))
            row = cur.fetchone()
    else:
        current = _counter(
            namespace, key, row["value"], row["version"], exists=True
        )
        if expected_version is not None and expected_version != row["version"]:
            raise VersionConflict(current)
        cur.execute(_UPDATE_COUNTER, (value, namespace, key))
        row = cur.fetchone()

    return _counter(namespace, key, row["value"], row["version"])


def set_value(
    namespace: str,
    key: str,
    value: int,
    idempotency_key: str,
    expected_version: int | None = None,
) -> dict:
    """Установить значение (reconciliation) с идемпотентностью и CAS."""
    namespace = normalize_namespace(namespace)
    key = normalize_key(key)
    value = _validate_value(value)
    idempotency_key = _validate_idempotency_key(idempotency_key)
    if expected_version is not None:
        if (
            isinstance(expected_version, bool)
            or not isinstance(expected_version, int)
            or expected_version < 0
        ):
            raise ValueError(
                "expected_version: ожидается неотрицательное целое или None"
            )

    payload = {
        "namespace": namespace,
        "key": key,
        "value": value,
        "expected_version": expected_version,
    }
    payload_hash = _payload_hash(payload)

    with _db_connection() as conn:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    _INSERT_COMMAND,
                    (idempotency_key, payload_hash, Json(payload)),
                )
                if cur.fetchone() is None:
                    counter = _read_command_counter(
                        cur, idempotency_key, payload_hash
                    )
                    duplicate = True
                else:
                    counter = _set_value_locked(
                        cur, namespace, key, value, expected_version
                    )
                    cur.execute(
                        _SAVE_COMMAND_RESPONSE,
                        (Json(counter), idempotency_key),
                    )
                    duplicate = False

    # См. apply: на replay не пишем в кэш старый сохранённый ответ.
    if not duplicate:
        _cache_results([counter])
    return counter


def get_one(namespace: str, key: str, use_cache: bool = True) -> dict:
    """Cache-aside чтение; use_cache=False — свежее чтение из PostgreSQL.

    Отсутствующий счётчик — value=0, exists=False.
    """
    namespace = normalize_namespace(namespace)
    key = normalize_key(key)

    cached = cache.get_one(namespace, key) if use_cache else None
    if cached is not None:
        return _counter(
            namespace, key, cached["value"], cached["version"], exists=True
        )

    with _db_connection() as conn:
        with conn:
            with conn.cursor() as cur:
                cur.execute(_SELECT_COUNTER, (namespace, key))
                row = cur.fetchone()

    if row is None:
        return _counter(namespace, key, 0, 0, exists=False)

    counter = _counter(namespace, key, row["value"], row["version"])
    if use_cache:
        cache.set_one(namespace, key, counter["value"], counter["version"])
    return counter


def get_many(namespace: str, keys, use_cache: bool = True) -> list:
    """Batch-чтение: кэш pipeline-ом, недостающие — одним SQL; порядок keys сохранён.

    use_cache=False — все ключи читаются из PostgreSQL (reconciliation).
    """
    namespace = normalize_namespace(namespace)
    if not isinstance(keys, (list, tuple)):
        keys = list(keys)
    canonical_keys = [normalize_key(key) for key in keys]
    unique_keys = list(dict.fromkeys(canonical_keys))

    if use_cache:
        cached = cache.get_many(namespace, unique_keys) if unique_keys else {}
    else:
        cached = {}
    missing = [key for key in unique_keys if key not in cached]

    if missing:
        with _db_connection() as conn:
            with conn:
                with conn.cursor() as cur:
                    cur.execute(_SELECT_MANY, (namespace, missing))
                    rows = cur.fetchall()
        found = []
        for row in rows:
            cached[row["key"]] = {
                "value": row["value"],
                "version": row["version"],
            }
            found.append((row["key"], row["value"], row["version"]))
        if found and use_cache:
            cache.set_many(namespace, found)

    result = []
    for key in canonical_keys:
        hit = cached.get(key)
        if hit is None:
            result.append(_counter(namespace, key, 0, 0, exists=False))
        else:
            result.append(
                _counter(
                    namespace, key, hit["value"], hit["version"], exists=True
                )
            )
    return result


def list_counters(namespace: str, prefix, limit: int = 1000) -> list:
    """Листинг по namespace и литеральному prefix (не LIKE), ORDER BY key."""
    namespace = normalize_namespace(namespace)
    prefix = _normalize_prefix(prefix)
    limit = _validate_limit(limit)

    with _db_connection() as conn:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    _LIST_COUNTERS,
                    (namespace, prefix, prefix, limit),
                )
                rows = cur.fetchall()

    return [
        _counter(namespace, row["key"], row["value"], row["version"])
        for row in rows
    ]
