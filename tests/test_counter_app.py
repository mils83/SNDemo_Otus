# -*- coding: utf-8 -*-
"""Юнит-тесты HTTP API counter-сервиса (TestClient, без PostgreSQL и Redis).

store подменяется фейком через monkeypatch, поэтому тесты не ходят в сеть:
проверяются авторизация, нормализация ключей на границе API и маппинг
исключений store в HTTP-коды.
"""
import pytest
from fastapi.testclient import TestClient

import counter.main as counter_main
from counter import store as real_store

TOKEN = {"X-Service-Token": "counter-internal-token"}
COUNTER = {
    "namespace": "unread",
    "key": "user42",
    "value": 5,
    "version": 2,
    "exists": True,
}


class FakeStore:
    """Фейк counter.store: записывает вызовы и отдаёт заготовленные ответы."""

    def __init__(self):
        self.calls = []
        self.apply_result = {"results": [], "duplicate": False}
        self.apply_error = None
        self.get_one_result = dict(COUNTER)
        self.get_one_error = None
        self.get_many_result = None
        self.get_many_error = None
        self.list_result = []
        self.list_error = None
        self.set_result = dict(COUNTER)
        self.set_error = None

    # Нормализация — реальная: API обязан звать её на границе.
    def normalize_namespace(self, raw):
        return real_store.normalize_namespace(raw)

    def normalize_key(self, raw):
        return real_store.normalize_key(raw)

    def apply(self, operations, idempotency_key):
        self.calls.append(("apply", operations, idempotency_key))
        if self.apply_error is not None:
            raise self.apply_error
        return self.apply_result

    def get_one(self, namespace, key, use_cache=True):
        self.calls.append(("get_one", namespace, key, use_cache))
        if self.get_one_error is not None:
            raise self.get_one_error
        return self.get_one_result

    def get_many(self, namespace, keys, use_cache=True):
        self.calls.append(("get_many", namespace, list(keys), use_cache))
        if self.get_many_error is not None:
            raise self.get_many_error
        if self.get_many_result is not None:
            return self.get_many_result
        return [
            {
                "namespace": namespace,
                "key": key,
                "value": 0,
                "version": 0,
                "exists": False,
            }
            for key in keys
        ]

    def list_counters(self, namespace, prefix, limit=1000):
        self.calls.append(("list_counters", namespace, prefix, limit))
        if self.list_error is not None:
            raise self.list_error
        return self.list_result

    def set_value(
        self, namespace, key, value, idempotency_key, expected_version=None
    ):
        self.calls.append(
            ("set_value", namespace, key, value, idempotency_key,
             expected_version)
        )
        if self.set_error is not None:
            raise self.set_error
        return self.set_result


@pytest.fixture
def fake_store(monkeypatch):
    fake = FakeStore()
    monkeypatch.setattr(counter_main, "store", fake)
    return fake


@pytest.fixture
def client():
    with TestClient(counter_main.app) as test_client:
        yield test_client


# --- Авторизация и служебные эндпоинты --------------------------------------

def test_v1_requires_service_token(client, fake_store):
    assert client.get("/v1/counters/unread/user42").status_code == 401
    assert client.get(
        "/v1/counters/unread/user42",
        headers={"X-Service-Token": "wrong-token"},
    ).status_code == 401
    assert client.get(
        "/v1/counters/unread/user42", headers=TOKEN
    ).status_code == 200


def test_healthz_and_metrics_are_open(client):
    health = client.get("/healthz")
    metrics = client.get("/metrics")

    assert health.status_code == 200
    assert health.json() == {"status": "ok"}
    assert metrics.status_code == 200
    assert "counter_requests_total" in metrics.text
    assert "counter_cache_hits_total" in metrics.text


def test_requests_metric_has_op_and_status(client, fake_store):
    labels = {"op": "get", "status": "200"}
    before = counter_main.COUNTER_REQUESTS.labels(**labels)._value.get()

    client.get("/v1/counters/unread/user42", headers=TOKEN)

    assert (
        counter_main.COUNTER_REQUESTS.labels(**labels)._value.get()
        == before + 1
    )


# --- POST /v1/counters/apply ------------------------------------------------

def test_apply_normalizes_keys_and_hides_duplicate(client, fake_store):
    fake_store.apply_result = {"results": [COUNTER], "duplicate": False}

    r = client.post(
        "/v1/counters/apply",
        headers=TOKEN,
        json={
            "idempotency_key": "cmd-1",
            "operations": [
                {"namespace": "unread", "key": "User42", "delta": 2},
            ],
        },
    )

    assert r.status_code == 200
    assert r.json() == {"results": [COUNTER]}
    assert "duplicate" not in r.json()
    assert fake_store.calls == [
        ("apply", [{"namespace": "unread", "key": "user42", "delta": 2}],
         "cmd-1"),
    ]


def test_apply_duplicate_increments_metric(client, fake_store):
    fake_store.apply_result = {"results": [COUNTER], "duplicate": True}
    before = counter_main.COUNTER_DUPLICATES._value.get()

    r = client.post(
        "/v1/counters/apply",
        headers=TOKEN,
        json={
            "idempotency_key": "cmd-1",
            "operations": [
                {"namespace": "unread", "key": "user42", "delta": 0},
            ],
        },
    )

    assert r.status_code == 200
    assert r.json() == {"results": [COUNTER]}
    assert counter_main.COUNTER_DUPLICATES._value.get() == before + 1


def test_apply_idempotency_conflict_409(client, fake_store):
    fake_store.apply_error = real_store.IdempotencyConflict("cmd-1")

    r = client.post(
        "/v1/counters/apply",
        headers=TOKEN,
        json={
            "idempotency_key": "cmd-1",
            "operations": [
                {"namespace": "unread", "key": "user42", "delta": 1},
            ],
        },
    )

    assert r.status_code == 409


def test_apply_rejects_more_than_1000_operations(client, fake_store):
    operations = [
        {"namespace": "unread", "key": f"k{i}", "delta": 1}
        for i in range(1001)
    ]

    r = client.post(
        "/v1/counters/apply",
        headers=TOKEN,
        json={"idempotency_key": "cmd-1", "operations": operations},
    )

    assert r.status_code == 422
    assert fake_store.calls == []


def test_apply_invalid_key_422(client, fake_store):
    r = client.post(
        "/v1/counters/apply",
        headers=TOKEN,
        json={
            "idempotency_key": "cmd-1",
            "operations": [
                {"namespace": "unread", "key": "bad,key", "delta": 1},
            ],
        },
    )

    assert r.status_code == 422
    assert fake_store.calls == []


# --- GET /v1/counters --------------------------------------------------------

def test_get_many_normalizes_keys(client, fake_store):
    r = client.get(
        "/v1/counters",
        headers=TOKEN,
        params={"namespace": "unread", "keys": "User42,user42"},
    )

    assert r.status_code == 200
    assert fake_store.calls == [
        ("get_many", "unread", ["user42", "user42"], True),
    ]
    assert [item["key"] for item in r.json()["items"]] == ["user42", "user42"]


@pytest.mark.parametrize(
    "params",
    [
        {"namespace": "unread"},
        {"namespace": "unread", "keys": "a", "prefix": "p"},
    ],
)
def test_get_counters_requires_exactly_one_selector(
    client, fake_store, params
):
    r = client.get("/v1/counters", headers=TOKEN, params=params)

    assert r.status_code == 422
    assert fake_store.calls == []


def test_get_many_rejects_more_than_100_keys(client, fake_store):
    keys = ",".join(f"k{i}" for i in range(101))

    r = client.get(
        "/v1/counters",
        headers=TOKEN,
        params={"namespace": "unread", "keys": keys},
    )

    assert r.status_code == 422
    assert fake_store.calls == []


def test_get_many_accepts_100_keys(client, fake_store):
    keys = ",".join(f"k{i}" for i in range(100))

    r = client.get(
        "/v1/counters",
        headers=TOKEN,
        params={"namespace": "unread", "keys": keys},
    )

    assert r.status_code == 200
    assert len(r.json()["items"]) == 100


def test_list_by_prefix_normalizes_prefix(client, fake_store):
    fake_store.list_result = [COUNTER]

    r = client.get(
        "/v1/counters",
        headers=TOKEN,
        params={"namespace": "unread", "prefix": "User"},
    )

    assert r.status_code == 200
    assert r.json() == {"items": [COUNTER]}
    assert fake_store.calls == [("list_counters", "unread", "user", 1000)]


# --- GET /v1/counters/{namespace}/{key} -------------------------------------

def test_get_one_normalizes_path(client, fake_store):
    r = client.get("/v1/counters/unread/User42", headers=TOKEN)

    assert r.status_code == 200
    assert r.json() == COUNTER
    assert fake_store.calls == [("get_one", "unread", "user42", True)]


def test_get_one_fresh_bypasses_cache(client, fake_store):
    r = client.get("/v1/counters/unread/User42", headers=TOKEN, params={"fresh": 1})

    assert r.status_code == 200
    assert fake_store.calls == [("get_one", "unread", "user42", False)]


def test_get_many_fresh_bypasses_cache(client, fake_store):
    r = client.get(
        "/v1/counters",
        headers=TOKEN,
        params={"namespace": "unread", "keys": "User42", "fresh": 1},
    )

    assert r.status_code == 200
    assert fake_store.calls == [("get_many", "unread", ["user42"], False)]


def test_get_one_db_unavailable_503(client, fake_store):
    fake_store.get_one_error = real_store.CounterDBUnavailable("down")

    r = client.get("/v1/counters/unread/user42", headers=TOKEN)

    assert r.status_code == 503


def test_get_one_invalid_namespace_422(client, fake_store):
    r = client.get("/v1/counters/Unread/user42", headers=TOKEN)

    assert r.status_code == 422
    assert fake_store.calls == []


# --- POST /v1/counters/{namespace}/{key}/increment -------------------------

def test_increment_wraps_apply(client, fake_store):
    fake_store.apply_result = {"results": [COUNTER], "duplicate": False}

    r = client.post(
        "/v1/counters/unread/User42/increment",
        headers=TOKEN,
        json={"delta": 3, "idempotency_key": "inc-1"},
    )

    assert r.status_code == 200
    assert r.json() == COUNTER
    assert fake_store.calls == [
        ("apply", [{"namespace": "unread", "key": "user42", "delta": 3}],
         "inc-1"),
    ]


# --- PUT /v1/counters/{namespace}/{key} ------------------------------------

def test_set_value_put_passes_expected_version(client, fake_store):
    r = client.put(
        "/v1/counters/unread/User42",
        headers=TOKEN,
        json={"value": 10, "idempotency_key": "rec-1", "expected_version": 2},
    )

    assert r.status_code == 200
    assert r.json() == COUNTER
    assert fake_store.calls == [
        ("set_value", "unread", "user42", 10, "rec-1", 2),
    ]


def test_set_value_version_conflict_409_with_current(client, fake_store):
    current = {
        "namespace": "unread",
        "key": "user42",
        "value": 7,
        "version": 3,
        "exists": True,
    }
    fake_store.set_error = real_store.VersionConflict(current)

    r = client.put(
        "/v1/counters/unread/user42",
        headers=TOKEN,
        json={"value": 10, "idempotency_key": "rec-1", "expected_version": 2},
    )

    assert r.status_code == 409
    assert r.json()["detail"]["current"] == current
