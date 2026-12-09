# -*- coding: utf-8 -*-
"""FastAPI-приложение чат-сервиса: REST v1 диалогов.

Запуск: uvicorn chat.main:app --host 0.0.0.0 --port 8000 (контейнер chat).
Сервис сам проверяет JWT общим с монолитом секретом (env JWT_SECRET) и не
зависит от монолита; сообщения хранит chat.store (Tarantool или Citus-baseline).
Фасад старого API /dialog/* в монолите проксирует сюда (Task 4).
"""
import logging

from fastapi import Depends, FastAPI, HTTPException, Query, Response, status
from fastapi.security import OAuth2PasswordBearer
from jose import JWTError, jwt
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from pydantic import BaseModel, Field

import counter_client
import dialogs
from auth import ALGORITHM, SECRET_KEY
from chat import store
from chat.store import BackendUnavailable
from counter_client import CounterRejected, CounterUnavailable
from database import get_db_connection, put_db_connection
from request_id import RequestIdMiddleware

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(name)s: %(message)s")

app = FastAPI(title="Chat Service")
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="login")
app.add_middleware(RequestIdMiddleware)

# source — откуда взято значение (counter или фактический подсчёт), status —
# исход операции. Read-эндпоинт пишет source="tarantool": счётчика там нет.
UNREAD_REQUESTS = Counter(
    "chat_unread_requests_total", "Запросы read/unread чата",
    ["source", "status"])


class MessageCreate(BaseModel):
    text: str


class ReadRequest(BaseModel):
    last_read_id: int | None = Field(default=None, ge=0)


def get_current_user_id(token: str = Depends(oauth2_scheme)) -> int:
    """Пользователь из JWT: claim uid, для старых токенов — fallback sub → users.

    Логика сознательно дублирует монолит: сервис проверяет токен сам и не
    ходит в монолит за пользователем.
    """
    credentials_exception = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Could not validate credentials",
        headers={"WWW-Authenticate": "Bearer"},
    )
    try:
        payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
    except JWTError:
        raise credentials_exception
    uid = payload.get("uid")
    if uid is not None:
        try:
            return int(uid)
        except (TypeError, ValueError):
            # Битый claim uid — та же 401, что и невалидный токен, а не 500.
            raise credentials_exception
    username = payload.get("sub")
    if username is None:
        raise credentials_exception
    conn = get_db_connection()
    cursor = conn.cursor()
    try:
        cursor.execute("SELECT id FROM users WHERE username = %s", (username,))
        row = cursor.fetchone()
    finally:
        cursor.close()
        put_db_connection(conn)
    if not row:
        raise credentials_exception
    return row['id']


def _user_exists(user_id: int) -> bool:
    """Получатель есть в users: FK распределённой messages не проверяет.

    Отдельная функция — точка подмены в юнит-тестах.
    """
    conn = get_db_connection()
    cursor = conn.cursor()
    try:
        cursor.execute("SELECT id FROM users WHERE id = %s", (user_id,))
        return cursor.fetchone() is not None
    finally:
        cursor.close()
        put_db_connection(conn)


@app.post("/v1/dialogs/{user_id}/messages", status_code=status.HTTP_201_CREATED)
def send_message(
    user_id: int,
    body: MessageCreate,
    current_user_id: int = Depends(get_current_user_id),
):
    """Отправить сообщение собеседнику user_id; 404 проверяется до хранилища."""
    if not _user_exists(user_id):
        raise HTTPException(status_code=404, detail="User not found")
    try:
        outcome = store.send(current_user_id, user_id, body.text)
    except BackendUnavailable:
        raise HTTPException(status_code=503, detail="Dialog storage unavailable")
    if outcome.get("ok"):
        return {"id": outcome["id"], "created_at": outcome["created_at"]}
    if outcome.get("error") == "self":
        raise HTTPException(
            status_code=400, detail="Нельзя отправить сообщение самому себе")
    raise HTTPException(status_code=500, detail="Dialog storage error")


@app.get("/v1/dialogs/{user_id}/messages")
def list_messages(
    user_id: int,
    limit: int = Query(50, ge=1, le=200),
    before_id: int | None = Query(None, ge=1),
    current_user_id: int = Depends(get_current_user_id),
):
    """Страница диалога от новых к старым; before_id — строго меньший id."""
    if not _user_exists(user_id):
        raise HTTPException(status_code=404, detail="User not found")
    try:
        return store.list_messages(
            current_user_id, user_id, limit=limit, before_id=before_id)
    except BackendUnavailable:
        raise HTTPException(status_code=503, detail="Dialog storage unavailable")


# --- Read/unread: counter + fallback на фактический подсчёт ------------------

def _require_tarantool() -> None:
    """Counter-интеграция есть только в tarantool-режиме.

    В postgres-baseline (режим сравнения прошлого ДЗ) второй SQL-путь для
    счётчиков не пишем: новые эндпоинты честно отвечают 501.
    """
    if store.backend() != "tarantool":
        raise HTTPException(
            status_code=501,
            detail="counter integration requires DIALOGS_BACKEND=tarantool",
        )


def _unread_from_counter(key: str, fallback) -> dict:
    """Значение unread из counter; при недоступности — фактический подсчёт.

    Значение клампится max(0, value): гонка read/send может дать временный
    минус, UI не должен его показывать. Если недоступен и Tarantool —
    штатный 503 чата.
    """
    try:
        payload = counter_client.get_one("unread", key)
    except (CounterUnavailable, CounterRejected):
        # counter недоступен или отклонил чтение (401/403/429/4xx): для
        # пользователя это деградация к фактическому подсчёту, не 500.
        try:
            actual = fallback()
        except BackendUnavailable:
            UNREAD_REQUESTS.labels(source="actual", status="unavailable").inc()
            raise HTTPException(
                status_code=503, detail="Dialog storage unavailable")
        UNREAD_REQUESTS.labels(source="actual", status="ok").inc()
        return {"unread": max(0, int(actual)), "source": "actual"}
    UNREAD_REQUESTS.labels(source="counter", status="ok").inc()
    value = int(payload.get("value") or 0)
    return {"unread": max(0, value), "source": "counter"}


@app.post("/v1/dialogs/{user_id}/read")
def mark_read(
    user_id: int,
    body: ReadRequest | None = None,
    current_user_id: int = Depends(get_current_user_id),
):
    """Отметить прочитанным диалог с user_id (last_read_id=None — всё).

    Локальная транзакция Tarantool обновляет read_state и кладёт декременты
    в outbox; counter догоняет через relay. Поэтому недоступность counter
    здесь не видна, а недоступность Tarantool — штатный 503.
    """
    _require_tarantool()
    if not _user_exists(user_id):
        raise HTTPException(status_code=404, detail="User not found")
    last_read_id = body.last_read_id if body is not None else None
    try:
        outcome = store.mark_read(current_user_id, user_id, last_read_id)
    except BackendUnavailable:
        UNREAD_REQUESTS.labels(source="tarantool", status="unavailable").inc()
        raise HTTPException(status_code=503, detail="Dialog storage unavailable")
    if outcome.get("ok"):
        UNREAD_REQUESTS.labels(source="tarantool", status="ok").inc()
        return {
            "last_read_id": outcome["last_read_id"],
            "marked": outcome["marked"],
            "outbox_id": outcome.get("outbox_id"),
        }
    if outcome.get("error") == "not_in_dialog":
        UNREAD_REQUESTS.labels(source="tarantool", status="not_in_dialog").inc()
        raise HTTPException(status_code=400, detail="Message not in dialog")
    UNREAD_REQUESTS.labels(source="tarantool", status="error").inc()
    raise HTTPException(status_code=500, detail="Dialog storage error")


@app.get("/v1/dialogs/{user_id}/unread")
def dialog_unread(
    user_id: int,
    current_user_id: int = Depends(get_current_user_id),
):
    """Непрочитанные в диалоге: counter, при сбое — фактический подсчёт."""
    _require_tarantool()
    if not _user_exists(user_id):
        raise HTTPException(status_code=404, detail="User not found")
    key = f"{current_user_id}:{dialogs.dialog_id(current_user_id, user_id)}"
    return _unread_from_counter(
        key, lambda: store.actual_unread(current_user_id, user_id))


@app.get("/v1/users/me/unread")
def total_unread(current_user_id: int = Depends(get_current_user_id)):
    """Суммарные непрочитанные по всем диалогам пользователя."""
    _require_tarantool()
    return _unread_from_counter(
        f"{current_user_id}:total",
        lambda: store.actual_unread_all(current_user_id)["total"],
    )


@app.get("/healthz")
def healthz():
    """Liveness-проверка для compose/балансировщика, без auth."""
    return {"status": "ok"}


@app.get("/metrics")
def prometheus_metrics():
    """Метрики Prometheus (включая dialog_request_* из chat.store), без auth."""
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)
