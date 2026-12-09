# -*- coding: utf-8 -*-
"""HTTP-клиент сервиса счётчиков для чата, relay и монолита.

Тонкая обёртка над `/v1` counter-сервиса: доменных знаний нет, только
service token, таймауты и маппинг ошибок. Сетевые сбои и 5xx поднимаются
как CounterUnavailable (команду можно повторить), 4xx — как CounterRejected
с телом ответа (повтор не поможет).
"""
import os
from urllib.parse import quote

import httpx

COUNTER_URL = os.getenv("COUNTER_URL", "http://localhost:8081").rstrip("/")
COUNTER_API_TOKEN = os.getenv(
    "COUNTER_API_TOKEN", "counter-internal-token"
)
COUNTER_TIMEOUT = float(os.getenv("COUNTER_TIMEOUT", "2"))

# Точка подмены транспорта в юнит-тестах (httpx.MockTransport).
_TRANSPORT = None


class CounterUnavailable(Exception):
    """Counter недоступен: таймаут, сетевая ошибка, 5xx или не-JSON."""


class CounterRejected(Exception):
    """Counter отклонил команду (4xx): тело ответа в payload."""

    def __init__(self, payload, status_code: int | None = None):
        self.payload = payload
        self.status_code = status_code
        super().__init__(f"counter отклонил запрос: {payload}")


def _client() -> httpx.Client:
    """HTTP-клиент на вызов: соединения не переиспользуем между запросами."""
    return httpx.Client(timeout=COUNTER_TIMEOUT, transport=_TRANSPORT)


def _request(
    method: str,
    path: str,
    *,
    params: dict | None = None,
    json: dict | None = None,
) -> dict:
    """Запрос в /v1 с service token; ошибки — CounterUnavailable/Rejected."""
    headers = {"X-Service-Token": COUNTER_API_TOKEN}
    try:
        with _client() as client:
            response = client.request(
                method, f"{COUNTER_URL}{path}",
                headers=headers, params=params, json=json,
            )
    except httpx.HTTPError as exc:
        raise CounterUnavailable(str(exc)) from exc

    if response.status_code >= 500:
        raise CounterUnavailable(
            f"counter service вернул {response.status_code}"
        )
    if response.status_code >= 400:
        try:
            payload = response.json()
        except ValueError:
            payload = {"detail": response.text}
        raise CounterRejected(payload, response.status_code)
    if not 200 <= response.status_code < 300:
        raise CounterUnavailable(
            f"counter service вернул {response.status_code}"
        )
    try:
        payload = response.json()
    except ValueError as exc:
        raise CounterUnavailable("counter service вернул не JSON") from exc
    if not isinstance(payload, dict):
        raise CounterUnavailable("counter service вернул не объект JSON")
    return payload


def _counter_path(namespace: str, key: str) -> str:
    """URL-encode namespace/key: ключи не должны ломать путь."""
    return f"/v1/counters/{quote(namespace, safe='')}/{quote(key, safe='')}"


def apply(operations: list[dict], idempotency_key: str) -> dict:
    """POST /v1/counters/apply: batch инкрементов/декрементов."""
    return _request(
        "POST",
        "/v1/counters/apply",
        json={
            "idempotency_key": idempotency_key,
            "operations": operations,
        },
    )


def get_one(namespace: str, key: str, fresh: bool = False) -> dict:
    """Одно значение: GET /v1/counters/{namespace}/{key}.

    fresh=True — обойти Redis и прочитать PostgreSQL (reconciliation).
    """
    params = {"fresh": 1} if fresh else None
    return _request("GET", _counter_path(namespace, key), params=params)


def get_many(namespace: str, keys, fresh: bool = False) -> list[dict]:
    """Batch-чтение: keys собираются в один параметр через запятую.

    fresh=True — обойти Redis и прочитать PostgreSQL (reconciliation).
    """
    params = {"namespace": namespace, "keys": ",".join(keys)}
    if fresh:
        params["fresh"] = 1
    payload = _request("GET", "/v1/counters", params=params)
    items = payload.get("items")
    if not isinstance(items, list):
        raise CounterUnavailable("counter service вернул не список items")
    return items


def list_counters(
    namespace: str, prefix: str = "", limit: int = 1000
) -> list[dict]:
    """Листинг по namespace/prefix: GET /v1/counters."""
    payload = _request(
        "GET",
        "/v1/counters",
        params={
            "namespace": namespace,
            "prefix": prefix,
            "limit": limit,
        },
    )
    items = payload.get("items")
    if not isinstance(items, list):
        raise CounterUnavailable("counter service вернул не список items")
    return items


def set_value(
    namespace: str,
    key: str,
    value: int,
    idempotency_key: str,
    expected_version: int | None = None,
) -> dict:
    """PUT /v1/counters/{namespace}/{key}: установка значения с CAS."""
    return _request(
        "PUT",
        _counter_path(namespace, key),
        json={
            "value": value,
            "idempotency_key": idempotency_key,
            "expected_version": expected_version,
        },
    )
