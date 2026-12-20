# -*- coding: utf-8 -*-
"""Юнит-тесты relay outbox → counter (фейки store и counter_client)."""
import json
import time

import pytest

from chat import relay
from chat.store import BackendUnavailable
from counter_client import CounterRejected, CounterUnavailable

OPERATIONS = [
    {"namespace": "unread", "key": "2:1:2", "delta": 1},
    {"namespace": "unread", "key": "2:total", "delta": 1},
]


def outbox_row(row_id=1, attempts=0, event_key="event-1", payload=None):
    """Строка outbox в форме, которую возвращает chat.store.outbox_pending."""
    if payload is None:
        payload = json.dumps({
            "idempotency_key": event_key,
            "operations": OPERATIONS,
        })
    return {
        "id": row_id,
        "event_key": event_key,
        "payload": payload,
        "status": "pending",
        "attempts": attempts,
        "next_attempt_at": 0,
        "last_error": "",
        "created_at": 1733664000,
    }


class FakeStore:
    def __init__(self):
        self.rows = {0: [], 1: []}
        self.pending_calls = []
        self.marks = []
        self.pending_down = set()
        self.mark_error = None

    def outbox_pending(self, node_index, limit=50):
        self.pending_calls.append((node_index, limit))
        if node_index in self.pending_down:
            raise BackendUnavailable(f"node {node_index} down")
        return list(self.rows.get(node_index, []))

    def outbox_mark(self, node_index, row_id, status, attempts,
                    next_attempt_at, last_error=""):
        if self.mark_error is not None:
            raise self.mark_error
        self.marks.append({
            "node": node_index, "id": row_id, "status": status,
            "attempts": attempts, "next_attempt_at": next_attempt_at,
            "last_error": last_error,
        })


class FakeCounter:
    def __init__(self):
        self.calls = []
        self.error = None

    def apply(self, operations, idempotency_key):
        self.calls.append((operations, idempotency_key))
        if self.error is not None:
            raise self.error
        return {"applied": len(operations)}


@pytest.fixture
def fake_store(monkeypatch):
    fake = FakeStore()
    monkeypatch.setattr(relay, "store", fake)
    return fake


@pytest.fixture
def fake_counter(monkeypatch):
    fake = FakeCounter()
    monkeypatch.setattr(relay, "counter_client", fake)
    return fake


# --- process_pending --------------------------------------------------------

def test_process_pending_success(fake_store, fake_counter):
    fake_store.rows[0] = [outbox_row()]

    processed = relay.process_pending(0)

    assert processed == 1
    assert fake_counter.calls == [(OPERATIONS, "event-1")]
    assert fake_store.pending_calls == [(0, 50)]
    assert len(fake_store.marks) == 1
    mark = fake_store.marks[0]
    assert mark["status"] == "sent"
    assert mark["attempts"] == 1
    assert mark["next_attempt_at"] == 0
    assert mark["last_error"] == ""


def test_process_pending_failure_backoff(fake_store, fake_counter):
    fake_store.rows[0] = [outbox_row(attempts=0)]
    fake_counter.error = CounterUnavailable("counter down")
    before = int(time.time())

    processed = relay.process_pending(0)

    assert processed == 0
    assert len(fake_store.marks) == 1
    mark = fake_store.marks[0]
    assert mark["status"] == "pending"
    assert mark["attempts"] == 1
    assert mark["next_attempt_at"] > before
    assert "counter down" in mark["last_error"]


def test_process_pending_rejected_marks_failed(fake_store, fake_counter):
    fake_store.rows[0] = [outbox_row()]
    fake_counter.error = CounterRejected({"detail": "idempotency conflict"})

    processed = relay.process_pending(0)

    assert processed == 0
    mark = fake_store.marks[0]
    assert mark["status"] == "failed"
    assert mark["attempts"] == 1
    assert mark["next_attempt_at"] == 0
    assert "idempotency conflict" in mark["last_error"]


@pytest.mark.parametrize("status_code", [401, 403, 429])
def test_process_pending_temporary_rejection_retries(
    fake_store, fake_counter, status_code
):
    """401/403/429 — временные: pending с backoff, не DLQ."""
    fake_store.rows[0] = [outbox_row()]
    fake_counter.error = CounterRejected(
        {"detail": "try later"}, status_code)
    before = int(time.time())

    processed = relay.process_pending(0)

    assert processed == 0
    mark = fake_store.marks[0]
    assert mark["status"] == "pending"
    assert mark["attempts"] == 1
    assert mark["next_attempt_at"] > before
    assert "try later" in mark["last_error"]


def test_process_pending_unexpected_error_retries(fake_store, fake_counter):
    """Неожиданная ошибка строки: attempts+1 и backoff, а не hot-loop."""
    fake_store.rows[0] = [outbox_row(attempts=2)]
    fake_counter.error = ValueError("boom")
    before = int(time.time())

    processed = relay.process_pending(0)

    assert processed == 0
    mark = fake_store.marks[0]
    assert mark["status"] == "pending"
    assert mark["attempts"] == 3
    assert mark["next_attempt_at"] > before
    assert "unexpected" in mark["last_error"]


def test_process_pending_max_attempts_marks_failed(fake_store, fake_counter):
    fake_store.rows[0] = [outbox_row(attempts=20)]
    fake_counter.error = CounterUnavailable("counter down")

    relay.process_pending(0)

    mark = fake_store.marks[0]
    assert mark["status"] == "failed"
    assert mark["next_attempt_at"] == 0


def test_process_pending_bad_payload_marks_failed(fake_store, fake_counter):
    fake_store.rows[0] = [outbox_row(payload="{не json")]

    # Битый payload не роняет цикл: строка уходит в DLQ, остальные живут.
    processed = relay.process_pending(0)

    assert processed == 0
    assert fake_counter.calls == []
    mark = fake_store.marks[0]
    assert mark["status"] == "failed"
    assert mark["last_error"]


def test_process_pending_missing_operations_marks_failed(fake_store, fake_counter):
    fake_store.rows[0] = [outbox_row(payload=json.dumps({"event": "x"}))]

    relay.process_pending(0)

    assert fake_counter.calls == []
    assert fake_store.marks[0]["status"] == "failed"


def test_process_pending_continues_after_bad_row(fake_store, fake_counter):
    fake_store.rows[0] = [
        outbox_row(row_id=1, payload="broken"),
        outbox_row(row_id=2, event_key="event-2"),
    ]

    processed = relay.process_pending(0)

    assert processed == 1
    assert [mark["id"] for mark in fake_store.marks] == [1, 2]
    assert fake_store.marks[0]["status"] == "failed"
    assert fake_store.marks[1]["status"] == "sent"


def test_process_pending_node_down_propagates(fake_store, fake_counter):
    """Падение узла — BackendUnavailable; цикл main ловит его по узлам."""
    fake_store.pending_down.add(0)

    with pytest.raises(BackendUnavailable):
        relay.process_pending(0)


# --- backoff ----------------------------------------------------------------

def test_backoff_caps_at_30():
    assert relay.backoff(1) == 1
    assert relay.backoff(5) == 16
    assert relay.backoff(10) == 30


def test_backoff_monotonic():
    values = [relay.backoff(attempt) for attempt in range(1, 11)]
    assert values == sorted(values)
    assert values == [1, 2, 4, 8, 16, 30, 30, 30, 30, 30]
