# -*- coding: utf-8 -*-
"""Redis-кэш счётчиков: cache-aside с versioned-заполнением.

Ключ — counter:{namespace}:{key}, значение — hash {value, version}.
Все операции best-effort: RedisError логируется и не выходит наружу.
При отказе Redis включается circuit breaker на 5 секунд — чтения уходят
в PostgreSQL, сервис не отвечает 503 (дизайн, раздел 8). Ключи, которые
могли остаться stale (сбой заполнения или открытый breaker), запоминаются
и удаляются одним batch DEL при первой операции после закрытия breaker.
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

# Ключи, которые могли остаться stale после отказа Redis: заполнение не
# удалось или breaker был открыт. При следующей операции после закрытия
# breaker удаляются одним batch DEL до чтения.
_dirty_keys: set[str] = set()
_dirty_lock = threading.Lock()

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


def _mark_dirty(redis_keys) -> None:
    """Запомнить ключи для batch-удаления после восстановления Redis."""
    keys = [key for key in redis_keys if key]
    if not keys:
        return
    with _dirty_lock:
        _dirty_keys.update(keys)


def _flush_dirty() -> None:
    """Удалить накопленные stale-ключи одним DEL (breaker уже закрыт)."""
    with _dirty_lock:
        if not _dirty_keys:
            return
        keys = list(_dirty_keys)
    try:
        get_redis().delete(*keys)
    except redis.RedisError as exc:
        _on_failure("flush_dirty", exc)
        return
    with _dirty_lock:
        _dirty_keys.difference_update(keys)
    logger.info("кэш: удалено stale-ключей после сбоя Redis: %d", len(keys))


def _ready(redis_keys) -> bool:
    """Можно ли трогать Redis: закрыть breaker, снять dirty, проверить снова."""
    if _breaker_open():
        _mark_dirty(redis_keys)
        return False
    _flush_dirty()
    if _breaker_open():
        # Удаление dirty-ключей снова упало: breaker открыт, ключи остались.
        _mark_dirty(redis_keys)
        return False
    return True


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
    redis_key = _cache_key(namespace, key)
    if not _ready([redis_key]):
        return None
    try:
        raw = get_redis().hmget(redis_key, "value", "version")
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
    if not keys:
        return {}
    redis_keys = [_cache_key(namespace, key) for key in keys]
    if not _ready(redis_keys):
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
    redis_key = _cache_key(namespace, key)
    if not _ready([redis_key]):
        return
    try:
        get_redis().register_script(_FILL_LUA)(
            keys=[redis_key],
            args=[value, version, COUNTER_CACHE_TTL],
        )
    except redis.RedisError as exc:
        # Breaker открываем до cleanup: следующий успешный cache-op удалит
        # ключ одним batch DEL, пока TTL не отдал stale-значение.
        _on_failure("set_one", exc)
        _mark_dirty([redis_key])


def set_many(namespace: str, items) -> None:
    """Пакетное versioned-заполнение: items = [(key, value, version), ...]."""
    items = list(items)
    if not items:
        return
    redis_keys = [_cache_key(namespace, key) for key, _, _ in items]
    if not _ready(redis_keys):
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
        # Никаких per-key DEL с сетевыми таймаутами: открываем breaker и
        # запоминаем ключи; batch DEL уйдёт после восстановления Redis.
        _on_failure("set_many", exc)
        _mark_dirty(redis_keys)


def invalidate(namespace: str, key: str) -> None:
    """Удалить ключ из кэша (best-effort)."""
    redis_key = _cache_key(namespace, key)
    if not _ready([redis_key]):
        return
    try:
        get_redis().delete(redis_key)
    except redis.RedisError as exc:
        _on_failure("invalidate", exc)
        _mark_dirty([redis_key])
