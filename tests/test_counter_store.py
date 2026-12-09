# -*- coding: utf-8 -*-
"""Юнит-тесты ядра counter-сервиса: без PostgreSQL и Redis.

Интеграционные сценарии с реальной БД — в tests/test_counter_store_db.py
(запускаются только в контейнере counter).
"""
import time

import pytest
import redis

from counter import cache, store


def test_normalize_key_lowercases():
    assert store.normalize_key("User42") == "user42"
    assert store.normalize_key("A:B-C.D_E") == "a:b-c.d_e"


@pytest.mark.parametrize("bad", ["a,b", "a/b", "a b", "", "x" * 201])
def test_normalize_key_rejects_invalid(bad):
    with pytest.raises(ValueError):
        store.normalize_key(bad)


def test_namespace_must_be_lowercase():
    assert store.normalize_namespace("unread") == "unread"
    with pytest.raises(ValueError):
        store.normalize_namespace("Unread")


def test_payload_hash_normalizes_keys():
    a = store._payload_hash({"operations": [{"namespace": "x", "key": "User42", "delta": 1}]})
    b = store._payload_hash({"operations": [{"namespace": "x", "key": "user42", "delta": 1}]})
    assert a == b


@pytest.mark.parametrize("delta", [1_000_000_001, -1_000_000_001])
def test_validate_delta_bounds(delta):
    with pytest.raises(ValueError):
        store._validate_delta(delta)
    assert store._validate_delta(1_000_000_000) == 1_000_000_000
    assert store._validate_delta(-1_000_000_000) == -1_000_000_000


def test_version_conflict_carries_current():
    current = {"namespace": "x", "key": "k", "value": 5, "version": 3, "exists": True}
    exc = store.VersionConflict(current)
    assert exc.current == current


class _BrokenRedis:
    """Фейковый Redis: любой вызов падает RedisError."""

    def hmget(self, *args, **kwargs):
        raise redis.RedisError("Redis недоступен")

    def pipeline(self, *args, **kwargs):
        raise redis.RedisError("Redis недоступен")

    def register_script(self, *args, **kwargs):
        raise redis.RedisError("Redis недоступен")

    def delete(self, *args, **kwargs):
        raise redis.RedisError("Redis недоступен")


def test_cache_failure_is_swallowed(monkeypatch):
    monkeypatch.setattr(cache, "_redis_client", _BrokenRedis())

    # get_one: отказ не выходит наружу и включает circuit breaker.
    monkeypatch.setattr(cache, "_breaker_until", 0.0)
    assert cache.get_one("unread", "user42") is None
    assert cache._breaker_until > time.monotonic()

    # Остальные операции также best-effort: RedisError поглощается.
    for call in (
        lambda: cache.get_many("unread", ["user42"]),
        lambda: cache.set_one("unread", "user42", 1, 1),
        lambda: cache.invalidate("unread", "user42"),
    ):
        monkeypatch.setattr(cache, "_breaker_until", 0.0)
        result = call()
        assert result is None or result == {}
