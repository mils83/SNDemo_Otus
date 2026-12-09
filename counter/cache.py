# -*- coding: utf-8 -*-
"""Redis-кэш счётчиков: cache-aside с versioned-заполнением.

Ключ — counter:{namespace}:{key}, значение — hash {value, version}.
Все операции best-effort: RedisError логируется и не выходит наружу.
При отказе Redis включается circuit breaker на 5 секунд — чтения уходят
в PostgreSQL, сервис не отвечает 503 (дизайн, раздел 8).
"""
import logging
import os
import threading
import time

import redis
from prometheus_client import Counter

logger = logging.getLogger("counter.cache")

COUNTER_REDIS_URL = os.getenv("COUNTER_REDIS_URL", "redis://localhost:6379/0")
COUNTER_CACHE_TTL = int(os.getenv("COUNTER_CACHE_TTL", "300"))

# Сколько секунд после RedisError не трогаем Redis.
BREAKER_SECONDS = 5.0

_redis_client = None
_redis_lock = threading.Lock()

_breaker_until = 0.0
_breaker_lock = threading.Lock()

# Метрики на default registry: counter.main отдаёт их через /metrics.
_hits = Counter("counter_cache_hits", "Попадания в Redis-кэш счётчиков")
_misses = Counter("counter_cache_misses", "Промахи Redis-кэша счётчиков")
_failures = Counter("counter_cache_failures", "Отказы Redis-кэша счётчиков")

# Заполнение только если версия не меньше уже лежащей в кэше: защита от
# гонки «промах -> старый SELECT -> запись поверх свежего».
# ARGV: value, version, ttl.
_FILL_LUA = """
local current = redis.call('HGET', KEYS[1], 'version')
if current and tonumber(current) > tonumber(ARGV[2]) then
    return 0
end
redis.call('HSET', KEYS[1], 'value', ARGV[1], 'version', ARGV[2])
redis.call('EXPIRE', KEYS[1], tonumber(ARGV[3]))
return 1
"""


def get_redis() -> redis.Redis:
    """Ленивый синглтон клиента (стиль feed_cache/database)."""
    global _redis_client
    if _redis_client is None:
        with _redis_lock:
            if _redis_client is None:
                _redis_client = redis.Redis.from_url(
                    COUNTER_REDIS_URL,
                    decode_responses=True,
                    socket_timeout=1,
                    socket_connect_timeout=0.5,
                )
    return _redis_client


def _cache_key(namespace: str, key: str) -> str:
    return f"counter:{namespace}:{key}"


def _breaker_open() -> bool:
    return time.monotonic() < _breaker_until


def _on_failure(op: str, exc: Exception) -> None:
    """Открыть circuit breaker и посчитать отказ; исключение не пробрасывается."""
    global _breaker_until
    with _breaker_lock:
        _breaker_until = time.monotonic() + BREAKER_SECONDS
    _failures.inc()
    logger.warning(
        "%s: Redis недоступен (%s); circuit breaker на %.0f с",
        op, exc, BREAKER_SECONDS,
    )


def _parse(raw) -> dict | None:
    """HMGET [value, version] -> dict; неполный/битый ответ считаем промахом."""
    if not raw or len(raw) < 2:
        return None
    value, version = raw[0], raw[1]
    if value is None or version is None:
        return None
    try:
        return {"value": int(value), "version": int(version)}
    except (TypeError, ValueError):
        return None


def get_one(namespace: str, key: str) -> dict | None:
    """Прочитать счётчик из кэша; промах/отказ Redis — None."""
    if _breaker_open():
        return None
    try:
        raw = get_redis().hmget(_cache_key(namespace, key), "value", "version")
    except redis.RedisError as exc:
        _on_failure("get_one", exc)
        return None
    counter = _parse(raw)
    if counter is None:
        _misses.inc()
    else:
        _hits.inc()
    return counter


def get_many(namespace: str, keys) -> dict:
    """Пакетное чтение pipeline-ом: {key: {value, version}} только по попаданиям."""
    keys = list(keys)
    if not keys or _breaker_open():
        return {}
    try:
        pipe = get_redis().pipeline(transaction=False)
        for key in keys:
            pipe.hmget(_cache_key(namespace, key), "value", "version")
        raw_values = pipe.execute()
    except redis.RedisError as exc:
        _on_failure("get_many", exc)
        return {}

    result = {}
    for key, raw in zip(keys, raw_values):
        counter = _parse(raw)
        if counter is None:
            _misses.inc()
        else:
            _hits.inc()
            result[key] = counter
    return result


def set_one(namespace: str, key: str, value: int, version: int) -> None:
    """Записать счётчик versioned-Lua (старая версия не перетирает новую)."""
    if _breaker_open():
        return
    redis_key = _cache_key(namespace, key)
    try:
        get_redis().register_script(_FILL_LUA)(
            keys=[redis_key],
            args=[value, version, COUNTER_CACHE_TTL],
        )
    except redis.RedisError as exc:
        # Если заполнение не удалось, ключ инвалидируется, чтобы следующее
        # чтение подняло значение из БД, а не отдало stale из кэша.
        _delete_quietly(redis_key)
        _on_failure("set_one", exc)


def set_many(namespace: str, items) -> None:
    """Пакетное versioned-заполнение: items = [(key, value, version), ...]."""
    items = list(items)
    if not items or _breaker_open():
        return
    try:
        pipe = get_redis().pipeline(transaction=False)
        for key, value, version in items:
            # EVAL целиком, а не EVALSHA: pipeline не умеет NOSCRIPT-fallback.
            pipe.eval(
                _FILL_LUA, 1, _cache_key(namespace, key),
                value, version, COUNTER_CACHE_TTL,
            )
        pipe.execute()
    except redis.RedisError as exc:
        for key, _, _ in items:
            _delete_quietly(_cache_key(namespace, key))
        _on_failure("set_many", exc)


def invalidate(namespace: str, key: str) -> None:
    """Удалить ключ из кэша (best-effort)."""
    if _breaker_open():
        return
    try:
        get_redis().delete(_cache_key(namespace, key))
    except redis.RedisError as exc:
        _on_failure("invalidate", exc)


def _delete_quietly(redis_key: str) -> None:
    """DEL в обход breaker: заполнение уже упало, пытаемся снять stale-ключ."""
    try:
        get_redis().delete(redis_key)
    except redis.RedisError:
        pass
