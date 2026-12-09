# -*- coding: utf-8 -*-
"""Юнит-тесты reconciliation счётчиков.

Проверяются чистые функции и CAS-починка без сети: сравнение expected/actual,
set_value с expected_version и повтор после 409, ожидание пустого outbox,
fresh-чтение и повторная проверка outbox перед fix.
"""
import pytest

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
        lambda namespace, key, fresh=False: {
            "value": 0, "version": 7, "exists": True})

    assert reconcile.fix_counter("posts", "9", 2, {"version": 3}) is True
    assert versions == [3, 7]


def test_fix_uses_current_from_409_body(monkeypatch):
    """409 с detail.current: authoritative-версия из тела, без свежего чтения."""
    versions = []

    def fake_set_value(namespace, key, value, idempotency_key,
                       expected_version=None):
        versions.append(expected_version)
        if len(versions) == 1:
            raise reconcile.counter_client.CounterRejected({
                "detail": {
                    "error": "version_conflict",
                    "current": {
                        "namespace": "unread", "key": key, "value": 1,
                        "version": 9, "exists": True,
                    },
                },
            }, 409)
        return {"value": value, "version": expected_version + 1}

    def boom(*args, **kwargs):
        raise AssertionError("fresh get_one не нужен при detail.current")

    monkeypatch.setattr(reconcile.counter_client, "set_value", fake_set_value)
    monkeypatch.setattr(reconcile.counter_client, "get_one", boom)

    assert reconcile.fix_counter(
        "unread", "5:total", 0, {"version": 3}) is True
    assert versions == [3, 9]


def test_read_counters_uses_fresh(monkeypatch):
    seen = {}

    def fake_get_many(namespace, keys, fresh=False):
        seen["namespace"] = namespace
        seen["keys"] = list(keys)
        seen["fresh"] = fresh
        return [
            {"key": key, "value": 0, "version": 0, "exists": False}
            for key in keys
        ]

    monkeypatch.setattr(reconcile.counter_client, "get_many", fake_get_many)

    result = reconcile.read_counters("posts", ["1", "2"])

    assert set(result) == {"1", "2"}
    assert seen == {"namespace": "posts", "keys": ["1", "2"], "fresh": True}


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


def test_unread_expected_stable_rechecks_before_fix(monkeypatch):
    calls = []
    values = iter([{"1:total": 1}, {"1:total": 2}])

    def fake_wait(timeout=30, no_wait=False):
        calls.append(("wait", timeout))
        return True

    def fake_expected(user_id):
        calls.append(("expected", user_id))
        return next(values)

    monkeypatch.setattr(reconcile, "wait_outbox", fake_wait)
    monkeypatch.setattr(reconcile, "unread_expected", fake_expected)

    assert reconcile.unread_expected_stable(1, fix=True) == {"1:total": 2}
    assert [call[0] for call in calls] == [
        "wait", "expected", "wait", "expected"]


def test_unread_expected_stable_aborts_if_outbox_refills(monkeypatch):
    results = iter([True, False])
    expected_calls = []

    monkeypatch.setattr(
        reconcile, "wait_outbox",
        lambda timeout=30, no_wait=False: next(results))
    monkeypatch.setattr(
        reconcile, "unread_expected",
        lambda user_id: expected_calls.append(user_id) or {})

    with pytest.raises(RuntimeError, match="перед fix"):
        reconcile.unread_expected_stable(1, fix=True)
    assert expected_calls == [1]


def test_unread_expected_stable_without_fix_waits_once(monkeypatch):
    calls = []

    monkeypatch.setattr(
        reconcile, "wait_outbox",
        lambda timeout=30, no_wait=False: calls.append("wait") or True)
    monkeypatch.setattr(
        reconcile, "unread_expected",
        lambda user_id: calls.append("expected") or {"1:total": 0})

    assert reconcile.unread_expected_stable(1) == {"1:total": 0}
    assert calls == ["wait", "expected"]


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
    monkeypatch.setattr(
        reconcile.counter_client, "list_counters",
        lambda namespace, prefix="", limit=1000: [])

    assert reconcile.posts_expected() == {"1": 2, "2": 5}
    assert "count(*) AS n" in executed["sql"]
    assert "GROUP BY author_user_id" in executed["sql"]
    assert executed["params"] == ()


def test_posts_expected_all_unions_existing_counters(monkeypatch):
    """SQL пуст, но posts:7 существует: --all должен увидеть его и поставить 0."""
    _fake_db(monkeypatch, [])
    seen = {}

    def fake_list(namespace, prefix="", limit=1000):
        seen.update({"namespace": namespace, "prefix": prefix, "limit": limit})
        return [{"key": "7", "value": 3, "version": 2, "exists": True}]

    monkeypatch.setattr(reconcile.counter_client, "list_counters", fake_list)

    assert reconcile.posts_expected() == {"7": 0}
    assert seen == {"namespace": "posts", "prefix": "", "limit": 1000}


def test_reconcile_fixes_zero_post_author(monkeypatch):
    """Автор без постов: drift posts:7=3 против ожидаемого 0 чинится."""
    state = {"value": 3}

    def fake_read(namespace, keys):
        return {
            key: {
                "namespace": namespace, "key": key,
                "value": state["value"], "version": 2, "exists": True,
            }
            for key in keys
        }

    def fake_fix(namespace, key, value, current):
        state["value"] = value
        return True

    monkeypatch.setattr(reconcile, "read_counters", fake_read)
    monkeypatch.setattr(reconcile, "fix_counter", fake_fix)

    result = reconcile.reconcile("posts", {"7": 0}, fix=True)

    assert result["drifted"] == 1
    assert result["fixed"] == 1
    assert result["remaining"] == 0


def test_posts_expected_single_user_zero(monkeypatch):
    executed = _fake_db(monkeypatch, [])

    assert reconcile.posts_expected(7) == {"7": 0}
    assert "WHERE author_user_id = %s" in executed["sql"]
    assert executed["params"] == (7,)
