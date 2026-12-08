"""Тесты сквозного X-Request-Id: мини-приложение с RequestIdMiddleware."""
from uuid import UUID

from fastapi import FastAPI
from fastapi.testclient import TestClient

from request_id import RequestIdMiddleware

app = FastAPI()
app.add_middleware(RequestIdMiddleware)


@app.get("/x")
def x():
    return {"ok": True}


client = TestClient(app)


def test_header_passthrough():
    client = TestClient(app)
    r = client.get("/x", headers={"X-Request-Id": "abc-123"})
    assert r.headers["x-request-id"] == "abc-123"

def test_generated_when_absent():
    r = client.get("/x")
    assert UUID(r.headers["x-request-id"]).hex  # не падает на парсинге

def test_invalid_header_replaced():
    r = client.get("/x", headers={"X-Request-Id": "x" * 65})
    assert r.headers["x-request-id"] != "x" * 65
    assert len(r.headers["x-request-id"]) == 36
