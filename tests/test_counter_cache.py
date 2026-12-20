# -*- coding: utf-8 -*-
"""Юнит-тесты dirty-key tracking кэша счётчиков (без реального Redis)."""
import time

import redis

from counter import cache


class _FailPipe:
    """Pipeline, который падает на execute: имитация обрыва Redis."""

    def eval(self, *args, **kwargs):
        pass

    def execute(self):
        raise redis.RedisError("Redis недоступен")


class _CountingRedis:
    """Redis только с pipeline: считает вызовы, delete не ожидается."""

    def __init__(self):
        self.calls = []

    def pipeline(self, transaction=False):
        self.calls.append("pipeline")
        return _FailPipe()

    def delete(self, *keys):
        self.calls.append(("delete", keys))
        return len(keys)


def _reset(monkeypatch, fake):
    monkeypatch.setattr(cache, "_redis_client", fake)
    monkeypatch.setattr(cache, "_breaker_until", 0.0)
    monkeypatch.setattr(cache, "_dirty_keys", set())


def test_set_many_failure_bounded_calls_and_dirty(monkeypatch):
    """100 ключей: один pipeline, ни одного per-key DEL, все ключи dirty."""
    fake = _CountingRedis()
    _reset(monkeypatch, fake)
    items = [(f"k{i}", i, i + 1) for i in range(100)]

    cache.set_many("unread", items)

    assert fake.calls == ["pipeline"]
    assert len(cache._dirty_keys) == 100
    assert cache._breaker_until > time.monotonic()


class _FakeRedis:
    """Redis с данными: удаление и чтение пишутся в общий order."""

    def __init__(self, data=None, fail=False):
        self.data = data or {}
        self.fail = fail
        self.order = []

    def delete(self, *keys):
        if self.fail:
            raise redis.RedisError("Redis недоступен")
        self.order.append(("delete", keys))
        for key in keys:
            self.data.pop(key, None)
        return len(keys)

    def hmget(self, key, *fields):
        if self.fail:
            raise redis.RedisError("Redis недоступен")
        self.order.append(("hmget", key))
        row = self.data.get(key)
        if row is None:
            return [None, None]
        return [str(row["value"]), str(row["version"])]

    def pipeline(self, transaction=False):
        self.order.append(("pipeline",))
        return _FailPipe()

    def register_script(self, script):
        raise redis.RedisError("Redis недоступен")


def test_recovery_deletes_dirty_key_before_read(monkeypatch):
    """После закрытия breaker stale-ключ удаляется batch DEL до HMGET."""
    stale_key = cache._cache_key("unread", "stale")
    fake = _FakeRedis(data={stale_key: {"value": 9, "version": 1}})
    _reset(monkeypatch, fake)
    monkeypatch.setattr(cache, "_dirty_keys", {stale_key})

    assert cache.get_one("unread", "stale") is None

    assert fake.order[0] == ("delete", (stale_key,))
    assert fake.order[1] == ("hmget", stale_key)
    assert cache._dirty_keys == set()


def test_fill_failure_marks_dirty_and_recovers(monkeypatch):
    """Сбой заполнения не делает per-key DEL; следующее чтение снимает stale."""
    cache_key = cache._cache_key("unread", "user42")
    fake = _FakeRedis(data={cache_key: {"value": 1, "version": 1}})
    _reset(monkeypatch, fake)

    cache.set_one("unread", "user42", 2, 2)
    assert cache_key in cache._dirty_keys
    assert not any(entry[0] == "delete" for entry in fake.order)

    # Breaker истёк, Redis восстановился: stale-ключ удаляется до чтения.
    monkeypatch.setattr(cache, "_breaker_until", 0.0)
    assert cache.get_one("unread", "user42") is None
    assert fake.order[-2] == ("delete", (cache_key,))
    assert fake.order[-1] == ("hmget", cache_key)
    assert cache._dirty_keys == set()
