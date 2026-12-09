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
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel

from auth import ALGORITHM, SECRET_KEY
from chat import store
from chat.store import BackendUnavailable
from database import get_db_connection, put_db_connection
from request_id import RequestIdMiddleware

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(name)s: %(message)s")

app = FastAPI(title="Chat Service")
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="login")
app.add_middleware(RequestIdMiddleware)


class MessageCreate(BaseModel):
    text: str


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


@app.get("/healthz")
def healthz():
    """Liveness-проверка для compose/балансировщика, без auth."""
    return {"status": "ok"}


@app.get("/metrics")
def prometheus_metrics():
    """Метрики Prometheus (включая dialog_request_* из chat.store), без auth."""
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)
