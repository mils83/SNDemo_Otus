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


def _unwrap_json(value):
    # psycopg2.extras.Json хранит исходный объект в .adapted.
    return getattr(value, "adapted", value)


class _FakeDatabase:
    """Мини-БД для сценария replay: журнал команд и таблица counters."""

    def __init__(self):
        self.commands = {}
        self.counters = {}


class _FakeCursor:
    def __init__(self, database):
        self.database = database
        self.result = None

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, sql, params=()):
        normalized = " ".join(sql.split())
        if "INSERT INTO counter_commands" in normalized:
            key, payload_hash, payload = params
            if key in self.database.commands:
                self.result = None
            else:
                self.database.commands[key] = {
                    "payload_hash": payload_hash,
                    "payload": _unwrap_json(payload),
                    "response": None,
                }
                self.result = {"idempotency_key": key}
        elif normalized.startswith("UPDATE counter_commands"):
            response, key = params
            self.database.commands[key]["response"] = _unwrap_json(response)
            self.result = None
        elif "FROM counter_commands" in normalized:
            row = self.database.commands.get(params[0])
            self.result = dict(row) if row is not None else None
        elif normalized.startswith("INSERT INTO counters"):
            namespace, key, delta = params
            row = self.database.counters.get((namespace, key))
            if row is None:
                row = {"value": delta, "version": 1}
            else:
                row["value"] += delta
                row["version"] += 1
            self.database.counters[(namespace, key)] = row
            self.result = dict(row)
        elif normalized.startswith("UPDATE counters"):
            value, namespace, key = params
            row = self.database.counters[(namespace, key)]
            row["value"] = value
            row["version"] += 1
            self.result = dict(row)
        elif "FROM counters" in normalized:
            row = self.database.counters.get((params[0], params[1]))
            self.result = dict(row) if row is not None else None
        else:
            raise AssertionError(f"неожиданный SQL: {normalized}")

    def fetchone(self):
        return self.result

    def close(self):
        pass


class _FakeConnection:
    closed = 0

    def __init__(self, database):
        self.database = database

    def cursor(self):
        return _FakeCursor(self.database)

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def rollback(self):
        pass


class _FakeCounterCache:
    """In-memory кэш счётчиков вместо Redis."""

    def __init__(self):
        self.data = {}

    def get_one(self, namespace, key):
        return self.data.get((namespace, key))

    def get_many(self, namespace, keys):
        return {
            key: self.data[(namespace, key)]
            for key in keys
            if (namespace, key) in self.data
        }

    def set_one(self, namespace, key, value, version):
        self.data[(namespace, key)] = {"value": value, "version": version}

    def set_many(self, namespace, items):
        for key, value, version in items:
            self.set_one(namespace, key, value, version)

    def invalidate(self, namespace, key):
        self.data.pop((namespace, key), None)


def _install_fake_store(monkeypatch):
    """Подменить counter-db и Redis фейками одного теста."""
    database = _FakeDatabase()
    monkeypatch.setattr(store.db, "get_conn", lambda: _FakeConnection(database))
    monkeypatch.setattr(store.db, "put_conn", lambda conn: None)

    fake_cache = _FakeCounterCache()
    for name in ("get_one", "get_many", "set_one", "set_many", "invalidate"):
        monkeypatch.setattr(store.cache, name, getattr(fake_cache, name))
    return database, fake_cache


def test_duplicate_replay_does_not_cache_stale_result(monkeypatch):
    """Replay старой команды при пустом кэше не затирает более новое значение."""
    _, fake_cache = _install_fake_store(monkeypatch)

    first_key = "command-a"
    operations = [{"namespace": "unread", "key": "User42", "delta": 1}]
    first = store.apply(operations, first_key)
    second = store.apply(operations, "command-b")
    assert first["results"][0]["value"] == 1
    assert second["results"][0]["value"] == 2

    # TTL/restart/eviction: ключа в кэше нет.
    fake_cache.data.clear()

    replay = store.apply(operations, first_key)
    assert replay["duplicate"] is True
    assert replay["results"][0]["value"] == 1  # сохранённый ответ старой команды

    current = store.get_one("unread", "user42")
    assert current["value"] == 2
    assert current["version"] == second["results"][0]["version"]


def test_get_one_fresh_bypasses_cache(monkeypatch):
    """use_cache=False читает PostgreSQL и не заполняет кэш."""
    _, fake_cache = _install_fake_store(monkeypatch)

    store.apply(
        [{"namespace": "unread", "key": "user42", "delta": 5}], "seed"
    )
    fake_cache.data.clear()

    fresh = store.get_one("unread", "user42", use_cache=False)

    assert fresh["value"] == 5
    assert fake_cache.data == {}


def test_set_value_replay_does_not_cache_stale_result(monkeypatch):
    """Повтор set_value также не пишет старый ответ в опустевший кэш."""
    _, fake_cache = _install_fake_store(monkeypatch)

    first = store.set_value("unread", "user42", 5, "set-a")
    second = store.set_value("unread", "user42", 9, "set-b")
    assert first["value"] == 5
    assert second["value"] == 9

    fake_cache.data.clear()

    replay = store.set_value("unread", "user42", 5, "set-a")
    assert replay == first

    current = store.get_one("unread", "user42")
    assert current["value"] == 9
    assert current["version"] == second["version"]
