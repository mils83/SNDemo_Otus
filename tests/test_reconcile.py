# -*- coding: utf-8 -*-
"""Юнит-тесты reconciliation счётчиков.

Проверяются чистые функции и CAS-починка без сети: сравнение expected/actual,
set_value с expected_version и повтор после 409, ожидание пустого outbox.
"""
from chat import store
from scripts import reconcile_counters as reconcile


def test_compare_counters_reports_drift():
    details = reconcile.compare_counters({"a": 1, "b": 2}, {"a": 1, "b": 0})

    assert details == [{"key": "b", "expected": 2, "actual": 0}]


def test_compare_counters_no_drift():
    assert reconcile.compare_counters({"a": 1, "b": 2}, {"a": 1, "b": 2}) == []


def test_compare_counters_treats_missing_as_zero():
    assert reconcile.compare_counters({"a": 3}, {}) == [
        {"key": "a", "expected": 3, "actual": 0}
    ]


def test_fix_uses_expected_version(monkeypatch):
    seen = {}

    def fake_set_value(namespace, key, value, idempotency_key,
                       expected_version=None):
        seen.update({
            "namespace": namespace,
            "key": key,
            "value": value,
            "idempotency_key": idempotency_key,
            "expected_version": expected_version,
        })
        return {
            "namespace": namespace, "key": key, "value": value,
            "version": expected_version + 1, "exists": True,
        }

    monkeypatch.setattr(reconcile.counter_client, "set_value", fake_set_value)

    ok = reconcile.fix_counter(
        "unread", "5:total", 3, {"value": 1, "version": 4, "exists": True})

    assert ok is True
    assert seen["namespace"] == "unread"
    assert seen["key"] == "5:total"
    assert seen["value"] == 3
    assert seen["expected_version"] == 4
    assert seen["idempotency_key"]


def test_fix_retries_after_version_conflict(monkeypatch):
    versions = []

    def fake_set_value(namespace, key, value, idempotency_key,
                       expected_version=None):
        versions.append(expected_version)
        if len(versions) == 1:
            raise reconcile.counter_client.CounterRejected(
                {"detail": "version_conflict"}, 409)
        return {"value": value, "version": expected_version + 1}

    monkeypatch.setattr(reconcile.counter_client, "set_value", fake_set_value)
    monkeypatch.setattr(
        reconcile.counter_client, "get_one",
        lambda namespace, key: {"value": 0, "version": 7, "exists": True})

    assert reconcile.fix_counter("posts", "9", 2, {"version": 3}) is True
    assert versions == [3, 7]


def test_wait_outbox_waits_until_zero(monkeypatch):
    pending = iter([1, 0])
    calls = []

    monkeypatch.setattr(store, "NODES", ["tarantool-test:3301"])
    monkeypatch.setattr(
        store, "outbox_pending_count",
        lambda node_index: calls.append(node_index) or next(pending))
    monkeypatch.setattr(reconcile.time, "sleep", lambda seconds: None)

    assert reconcile.wait_outbox(timeout=5) is True
    assert calls == [0, 0]


def test_wait_outbox_timeout(monkeypatch):
    clock = {"now": 100.0}

    monkeypatch.setattr(store, "NODES", ["tarantool-test:3301"])
    monkeypatch.setattr(store, "outbox_pending_count", lambda node_index: 1)
    monkeypatch.setattr(reconcile.time, "monotonic", lambda: clock["now"])

    def fake_sleep(seconds):
        clock["now"] += seconds

    monkeypatch.setattr(reconcile.time, "sleep", fake_sleep)

    assert reconcile.wait_outbox(timeout=2) is False


def test_wait_outbox_no_wait_skips_check(monkeypatch):
    def boom(node_index):
        raise AssertionError("outbox не должен проверяться с --no-wait")

    monkeypatch.setattr(store, "outbox_pending_count", boom)

    assert reconcile.wait_outbox(no_wait=True) is True


def _fake_db(monkeypatch, rows):
    """Фейковая БД: запоминает SQL/параметры и отдаёт заданные строки."""
    executed = {}

    class FakeCursor:
        def execute(self, sql, params):
            executed["sql"] = sql
            executed["params"] = params

        def fetchall(self):
            return rows

        def close(self):
            pass

    class FakeConnection:
        def cursor(self):
            return FakeCursor()

    monkeypatch.setattr(reconcile, "get_db_connection", lambda: FakeConnection())
    monkeypatch.setattr(reconcile, "put_db_connection", lambda conn: None)
    return executed


def test_posts_expected_groups_authors(monkeypatch):
    executed = _fake_db(monkeypatch, [
        {"author_user_id": 1, "n": 2},
        {"author_user_id": 2, "n": 5},
    ])

    assert reconcile.posts_expected() == {"1": 2, "2": 5}
    assert "count(*) AS n" in executed["sql"]
    assert "GROUP BY author_user_id" in executed["sql"]
    assert executed["params"] == ()


def test_posts_expected_single_user_zero(monkeypatch):
    executed = _fake_db(monkeypatch, [])

    assert reconcile.posts_expected(7) == {"7": 0}
    assert "WHERE author_user_id = %s" in executed["sql"]
    assert executed["params"] == (7,)
