# -*- coding: utf-8 -*-
"""Юнит-тесты HTTP-клиента counter-сервиса (httpx.MockTransport, без сети)."""
import json

import httpx
import pytest

import counter_client

COUNTER = {
    "namespace": "unread",
    "key": "user42",
    "value": 5,
    "version": 2,
    "exists": True,
}


def _use_transport(monkeypatch, handler):
    """Подменить транспорт httpx: запросы не уходят в сеть."""
    monkeypatch.setattr(
        counter_client, "_TRANSPORT", httpx.MockTransport(handler)
    )


def test_apply_posts_operations_with_service_token(monkeypatch):
    seen = {}

    def handler(request):
        seen["method"] = request.method
        seen["path"] = request.url.path
        seen["token"] = request.headers.get("x-service-token")
        seen["body"] = json.loads(request.content)
        return httpx.Response(200, json={"results": [COUNTER]})

    _use_transport(monkeypatch, handler)
    operations = [{"namespace": "unread", "key": "user42", "delta": 1}]

    result = counter_client.apply(operations, "cmd-1")

    assert result == {"results": [COUNTER]}
    assert seen["method"] == "POST"
    assert seen["path"] == "/v1/counters/apply"
    assert seen["token"] == counter_client.COUNTER_API_TOKEN
    assert seen["body"] == {
        "idempotency_key": "cmd-1",
        "operations": operations,
    }


def test_get_many_joins_keys_with_comma(monkeypatch):
    seen = {}

    def handler(request):
        seen["path"] = request.url.path
        seen["namespace"] = request.url.params.get("namespace")
        seen["keys"] = request.url.params.get("keys")
        return httpx.Response(200, json={"items": [COUNTER]})

    _use_transport(monkeypatch, handler)

    result = counter_client.get_many("unread", ["User42", "user43"])

    assert result == [COUNTER]
    assert seen["path"] == "/v1/counters"
    assert seen["namespace"] == "unread"
    assert seen["keys"] == "User42,user43"


def test_get_one_fresh_passes_query(monkeypatch):
    seen = {}

    def handler(request):
        seen["fresh"] = request.url.params.get("fresh")
        return httpx.Response(200, json=COUNTER)

    _use_transport(monkeypatch, handler)

    counter_client.get_one("unread", "user42", fresh=True)

    assert seen["fresh"] == "1"


def test_get_one_default_does_not_send_fresh(monkeypatch):
    seen = {}

    def handler(request):
        seen["fresh"] = request.url.params.get("fresh")
        return httpx.Response(200, json=COUNTER)

    _use_transport(monkeypatch, handler)

    counter_client.get_one("unread", "user42")

    assert seen["fresh"] is None


def test_get_one_returns_counter(monkeypatch):
    seen = {}

    def handler(request):
        seen["path"] = request.url.path
        return httpx.Response(200, json=COUNTER)

    _use_transport(monkeypatch, handler)

    result = counter_client.get_one("unread", "User42")

    assert result == COUNTER
    assert seen["path"] == "/v1/counters/unread/User42"


def test_get_many_fresh_passes_query(monkeypatch):
    seen = {}

    def handler(request):
        seen["keys"] = request.url.params.get("keys")
        seen["fresh"] = request.url.params.get("fresh")
        return httpx.Response(200, json={"items": []})

    _use_transport(monkeypatch, handler)

    counter_client.get_many("unread", ["a"], fresh=True)

    assert seen == {"keys": "a", "fresh": "1"}


def test_list_counters_passes_prefix(monkeypatch):
    seen = {}

    def handler(request):
        seen["path"] = request.url.path
        seen["namespace"] = request.url.params.get("namespace")
        seen["prefix"] = request.url.params.get("prefix")
        seen["limit"] = request.url.params.get("limit")
        return httpx.Response(200, json={"items": [COUNTER]})

    _use_transport(monkeypatch, handler)

    result = counter_client.list_counters("unread", "user", limit=10)

    assert result == [COUNTER]
    assert seen == {
        "path": "/v1/counters",
        "namespace": "unread",
        "prefix": "user",
        "limit": "10",
    }


def test_network_error_raises_unavailable(monkeypatch):
    def handler(request):
        raise httpx.ConnectError("counter недоступен", request=request)

    _use_transport(monkeypatch, handler)

    with pytest.raises(counter_client.CounterUnavailable):
        counter_client.get_one("unread", "user42")


def test_5xx_raises_unavailable(monkeypatch):
    def handler(request):
        return httpx.Response(503, json={"detail": "counter-db недоступна"})

    _use_transport(monkeypatch, handler)

    with pytest.raises(counter_client.CounterUnavailable):
        counter_client.apply(
            [{"namespace": "unread", "key": "user42", "delta": 1}], "cmd-1"
        )


def test_4xx_raises_rejected_with_payload(monkeypatch):
    body = {
        "detail": {
            "error": "version_conflict",
            "current": {
                "namespace": "unread",
                "key": "user42",
                "value": 7,
                "version": 3,
                "exists": True,
            },
        }
    }

    def handler(request):
        return httpx.Response(409, json=body)

    _use_transport(monkeypatch, handler)

    with pytest.raises(counter_client.CounterRejected) as exc_info:
        counter_client.set_value(
            "unread", "user42", 10, "rec-1", expected_version=2
        )

    assert exc_info.value.payload == body


def test_non_json_response_raises_unavailable(monkeypatch):
    def handler(request):
        return httpx.Response(
            200, content=b"<html>oops</html>",
            headers={"content-type": "text/html"},
        )

    _use_transport(monkeypatch, handler)

    with pytest.raises(counter_client.CounterUnavailable):
        counter_client.get_one("unread", "user42")


def test_set_value_sends_put_with_expected_version(monkeypatch):
    seen = {}

    def handler(request):
        seen["method"] = request.method
        seen["path"] = request.url.path
        seen["body"] = json.loads(request.content)
        return httpx.Response(200, json=COUNTER)

    _use_transport(monkeypatch, handler)

    result = counter_client.set_value(
        "unread", "User42", 10, "rec-1", expected_version=2
    )

    assert result == COUNTER
    assert seen["method"] == "PUT"
    assert seen["path"] == "/v1/counters/unread/User42"
    assert seen["body"] == {
        "value": 10,
        "idempotency_key": "rec-1",
        "expected_version": 2,
    }
