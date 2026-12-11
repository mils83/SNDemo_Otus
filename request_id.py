"""Сквозной X-Request-Id для монолита и сервисов.

Middleware читает входящий заголовок (или генерирует uuid4), кладёт id
в contextvar и добавляет его в ответ. get_request_id() доступен из любого
слоя приложения в рамках обработки запроса.
"""
import logging
import time
from contextvars import ContextVar
from uuid import uuid4

from starlette.middleware.base import BaseHTTPMiddleware

REQUEST_ID_HEADER = "X-Request-Id"
_MAX_REQUEST_ID_LENGTH = 64

logger = logging.getLogger("request_id")

_request_id: ContextVar[str] = ContextVar("request_id", default="")


def get_request_id() -> str:
    """Текущий request id из контекста или новый uuid4 вне запроса."""
    return _request_id.get() or str(uuid4())


def _is_valid(value: str) -> bool:
    """Непустой id длиной не более 64 символов."""
    return bool(value) and len(value) <= _MAX_REQUEST_ID_LENGTH


class RequestIdMiddleware(BaseHTTPMiddleware):
    """Читает/генерирует X-Request-Id, кладёт в contextvar и ответ."""

    async def dispatch(self, request, call_next):
        request_id = request.headers.get(REQUEST_ID_HEADER, "")
        if not _is_valid(request_id):
            request_id = str(uuid4())

        token = _request_id.set(request_id)
        started = time.perf_counter()
        status_code = 500
        try:
            response = await call_next(request)
            status_code = response.status_code
        finally:
            duration_ms = (time.perf_counter() - started) * 1000
            logger.info(
                "request_id=%s method=%s path=%s status=%s duration_ms=%.2f",
                request_id, request.method, request.url.path, status_code, duration_ms,
            )
            _request_id.reset(token)

        response.headers[REQUEST_ID_HEADER] = request_id
        return response
