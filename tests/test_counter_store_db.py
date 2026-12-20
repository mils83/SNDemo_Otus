# -*- coding: utf-8 -*-
"""Интеграционные тесты counter.store с реальной counter-db.

Запускаются только в контейнере counter (Task 3), где задан COUNTER_DB_HOST
и применён counter/init.sql. Локально без переменной тесты пропускаются.
"""
import os
import uuid

import pytest

pytestmark = pytest.mark.skipif(
    not os.getenv("COUNTER_DB_HOST"), reason="только в контейнере counter"
)

from counter import db, store  # noqa: E402


@pytest.fixture()
def namespace():
    """Уникальный namespace на тест: строки не пересекаются между прогонами."""
    return f"t{uuid.uuid4().hex[:12]}"


@pytest.fixture(autouse=True)
def cleanup(namespace):
    yield
    conn = db.get_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM counters WHERE namespace = %s", (namespace,))
                cur.execute(
                    "DELETE FROM counter_commands WHERE left(idempotency_key, %s) = %s",
                    (len(f"test:{namespace}:"), f"test:{namespace}:"),
                )
    finally:
        db.put_conn(conn)


def _idempotency_key(namespace):
    return f"test:{namespace}:{uuid.uuid4().hex}"


def test_apply_is_idempotent(namespace):
    operations = [{"namespace": namespace, "key": "User42", "delta": 5}]
    key = _idempotency_key(namespace)

    first = store.apply(operations, key)
    second = store.apply(operations, key)

    assert first["duplicate"] is False
    assert second["duplicate"] is True
    assert second["results"] == first["results"]
    assert store.get_one(namespace, "user42")["value"] == 5


def test_apply_idempotency_conflict_on_different_payload(namespace):
    key = _idempotency_key(namespace)
    store.apply(
        [{"namespace": namespace, "key": "conflict", "delta": 1}],
        key,
    )

    with pytest.raises(store.IdempotencyConflict):
        store.apply(
            [{"namespace": namespace, "key": "conflict", "delta": 2}],
            key,
        )

    assert store.get_one(namespace, "conflict")["value"] == 1


def test_apply_batch_updates_all(namespace):
    result = store.apply(
        [
            {"namespace": namespace, "key": "a:one", "delta": 2},
            {"namespace": namespace, "key": "a:two", "delta": 3},
        ],
        _idempotency_key(namespace),
    )

    assert [item["value"] for item in result["results"]] == [2, 3]
    counters = store.get_many(namespace, ["A:ONE", "A:TWO"])
    assert [item["key"] for item in counters] == ["a:one", "a:two"]
    assert [item["value"] for item in counters] == [2, 3]


def test_key_case_insensitive(namespace):
    store.apply(
        [{"namespace": namespace, "key": "User42", "delta": 1}],
        _idempotency_key(namespace),
    )

    counter = store.get_one(namespace, "user42")

    assert counter["key"] == "user42"
    assert counter["value"] == 1
    assert counter["exists"] is True


def test_set_expected_version_conflict(namespace):
    first = store.set_value(namespace, "cas", 10, _idempotency_key(namespace))

    with pytest.raises(store.VersionConflict) as exc_info:
        store.set_value(
            namespace,
            "cas",
            20,
            _idempotency_key(namespace),
            expected_version=first["version"] - 1,
        )

    assert exc_info.value.current["value"] == 10
    assert exc_info.value.current["version"] == first["version"]
    assert store.get_one(namespace, "cas")["value"] == 10


def test_get_many_and_list(namespace):
    store.apply(
        [
            {"namespace": namespace, "key": "unread:u1:d1", "delta": 1},
            {"namespace": namespace, "key": "unread:u1:total", "delta": 1},
            {"namespace": namespace, "key": "a_b:literal", "delta": 1},
            {"namespace": namespace, "key": "axb:literal", "delta": 1},
        ],
        _idempotency_key(namespace),
    )

    counters = store.get_many(
        namespace, ["UNREAD:U1:D1", "unread:u1:missing"]
    )
    assert [item["key"] for item in counters] == ["unread:u1:d1", "unread:u1:missing"]
    assert counters[0]["exists"] is True
    assert counters[0]["value"] == 1
    assert counters[1] == {
        "namespace": namespace,
        "key": "unread:u1:missing",
        "value": 0,
        "version": 0,
        "exists": False,
    }

    listed = store.list_counters(namespace, "Unread:U1:")
    assert [item["key"] for item in listed] == [
        "unread:u1:d1",
        "unread:u1:total",
    ]

    # `_` в prefix — литерал, а не wildcard LIKE.
    literal = store.list_counters(namespace, "a_b:")
    assert [item["key"] for item in literal] == ["a_b:literal"]


def test_negative_values_allowed(namespace):
    store.apply(
        [{"namespace": namespace, "key": "neg", "delta": -5}],
        _idempotency_key(namespace),
    )

    assert store.get_one(namespace, "neg")["value"] == -5
