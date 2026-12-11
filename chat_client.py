# -*- coding: utf-8 -*-
"""HTTP-клиент фасада монолита в чат-сервис (REST v1).

Таймауты, сетевые ошибки и 5xx чата поднимаются как ChatUnavailable — фасад
маппит их в прежний 503 «Dialog storage unavailable». X-Request-Id берётся из
контекста запроса: proxy_list листает все страницы диалога с одним id, чтобы
в логах чат-сервиса он был одной цепочкой.
"""
import os

import httpx

from request_id import get_request_id

CHAT_URL = os.getenv("CHAT_URL", "http://localhost:8100").rstrip("/")
CHAT_TIMEOUT = float(os.getenv("CHAT_TIMEOUT", "5"))

# Размер страницы v1: максимум, разрешённый контрактом чат-сервиса.
PAGE_LIMIT = 200

# Точка подмены транспорта в юнит-тестах (httpx.MockTransport).
_TRANSPORT = None


class ChatUnavailable(Exception):
    """Чат-сервис недоступен: таймаут, сетевая ошибка или 5xx."""


def _client() -> httpx.Client:
    """HTTP-клиент на вызов: соединения не переиспользуем между запросами."""
    return httpx.Client(timeout=CHAT_TIMEOUT, transport=_TRANSPORT)


def _request(
    method: str,
    path: str,
    auth_header: str,
    request_id: str,
    *,
    params: dict | None = None,
    json: dict | None = None,
) -> tuple[int, dict]:
    """Запрос в v1 с прозрачными заголовками; возвращает (status, тело)."""
    headers = {"Authorization": auth_header, "X-Request-Id": request_id}
    try:
        with _client() as client:
            response = client.request(
                method, f"{CHAT_URL}{path}",
                headers=headers, params=params, json=json,
            )
    except httpx.HTTPError as exc:
        raise ChatUnavailable(str(exc)) from exc
    if response.status_code >= 500:
        raise ChatUnavailable(f"chat service вернул {response.status_code}")
    try:
        payload = response.json()
    except ValueError as exc:
        raise ChatUnavailable("chat service вернул не JSON") from exc
    if not isinstance(payload, dict):
        raise ChatUnavailable("chat service вернул не объект JSON")
    return response.status_code, payload


def proxy_send(recipient_id: int, text: str, auth_header: str) -> tuple[int, dict]:
    """POST сообщения в v1; статус и тело отдаются фасаду для маппинга."""
    return _request(
        "POST", f"/v1/dialogs/{recipient_id}/messages",
        auth_header, get_request_id(), json={"text": text},
    )


def proxy_list(a: int, b: int, auth_header: str) -> list[dict]:
    """Весь диалог a↔b в порядке v1 (newest-first), собранный постранично.

    `a` — текущий пользователь (в v1 он берётся из JWT), `b` — собеседник из
    пути. Курсор следующей страницы — id последнего (самого старого) элемента.
    """
    request_id = get_request_id()
    messages: list[dict] = []
    before_id = None
    while True:
        params = {"limit": PAGE_LIMIT}
        if before_id is not None:
            params["before_id"] = before_id
        status, payload = _request(
            "GET", f"/v1/dialogs/{b}/messages", auth_header, request_id,
            params=params,
        )
        if status != 200:
            raise ChatUnavailable(f"chat service вернул {status}")
        page = payload.get("messages") or []
        messages.extend(page)
        # Пустая страница с has_more=true не должна крутить бесконечный цикл.
        if not payload.get("has_more") or not page:
            break
        before_id = page[-1]["id"]
    return messages
