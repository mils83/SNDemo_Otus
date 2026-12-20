# -*- coding: utf-8 -*-
"""Юнит-тесты best-effort счётчика постов в main.py.

Counter не должен ломать создание/удаление поста: helper глотает сетевые
ошибки и любые исключения клиента, возвращая False, и инкрементит
counter_sync_failed_total. Сеть и БД не используются.
"""
import httpx
import pytest

import counter_client
import main


def test_bump_posts_counter_calls_apply(monkeypatch):
    calls = []

    def fake_apply(operations, idempotency_key):
        calls.append((operations, idempotency_key))
        return {"results": []}

    monkeypatch.setattr(main.counter_client, "apply", fake_apply)

    assert main._bump_posts_counter(7, 1, "post:x:create") is True
    assert calls == [
        (
            [{"namespace": "posts", "key": "7", "delta": 1}],
            "post:x:create",
        )
    ]


def test_bump_posts_counter_swallows_unavailable(monkeypatch):
    def fake_apply(operations, idempotency_key):
        raise counter_client.CounterUnavailable("counter down")

    monkeypatch.setattr(main.counter_client, "apply", fake_apply)

    assert main._bump_posts_counter(7, 1, "post:x:create") is False


@pytest.mark.parametrize("error", [
    httpx.ConnectError("boom"),
    RuntimeError("bug"),
])
def test_bump_posts_counter_swallows_any_error(monkeypatch, error):
    def fake_apply(operations, idempotency_key):
        raise error

    monkeypatch.setattr(main.counter_client, "apply", fake_apply)

    assert main._bump_posts_counter(7, -1, "post:x:delete") is False
