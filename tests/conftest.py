"""Фикстуры интеграционных тестов ДЗ «Диалоги» (против поднятого стенда).

BASE_URL по умолчанию http://localhost:8000 — внутри контейнера app это сам app.
Подключение к БД — env как в database.py (в citus-стенде DB_HOST=coordinator).
"""
import os
from uuid import uuid4

import httpx
import psycopg2
import psycopg2.extras
import pytest

BASE_URL = os.getenv("BASE_URL", "http://localhost:8000")
PASSWORD = "testpass123"


@pytest.fixture(scope="session")
def users():
    """Регистрация A/B/C/D + логины; username уникален на каждый прогон."""
    result = {}
    with httpx.Client(base_url=BASE_URL, timeout=30) as client:
        for name in ("A", "B", "C", "D"):
            username = f"dialogtest_{uuid4().hex}"
            r = client.post("/user/register", json={
                "username": username, "password": PASSWORD,
                "first_name": "Тест", "last_name": "Тестов",
                "birth_date": "1990-01-01", "gender": "male",
                "interests": "тесты", "city": "Москва",
            })
            assert r.status_code == 201, f"register: {r.status_code} {r.text}"
            user_id = r.json()["id"]
            r = client.post("/login", data={"username": username, "password": PASSWORD})
            assert r.status_code == 200, f"login: {r.status_code} {r.text}"
            result[name] = {"id": user_id, "token": r.json()["access_token"]}
    return result


@pytest.fixture()
def client():
    with httpx.Client(base_url=BASE_URL, timeout=30) as c:
        yield c


@pytest.fixture()
def db():
    conn = psycopg2.connect(
        host=os.getenv("DB_HOST", "localhost"),
        port=os.getenv("DB_PORT", "5432"),
        dbname=os.getenv("DB_NAME", "social_network"),
        user=os.getenv("DB_USER", "postgres"),
        password=os.getenv("DB_PASSWORD", "postgres"),
        cursor_factory=psycopg2.extras.RealDictCursor,
    )
    yield conn
    conn.close()


def auth(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}