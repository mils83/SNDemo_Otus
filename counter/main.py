# -*- coding: utf-8 -*-
"""FastAPI-приложение сервиса счётчиков.

Запуск: uvicorn counter.main:app --host 0.0.0.0 --port 8081 (контейнер counter).
Все /v1-эндпоинты закрыты общим service token; /healthz и /metrics открыты.
Namespace/key нормализуются на границе API через counter.store.normalize_*,
поэтому в store и в ответах попадает только каноническая форма.
"""
import hmac
import os
import time

from fastapi import (
    APIRouter,
    Depends,
    FastAPI,
    Header,
    HTTPException,
    Query,
    Request,
    Response,
    status,
)
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from pydantic import BaseModel, Field

from request_id import RequestIdMiddleware

from . import store
from .store import CounterDBUnavailable, IdempotencyConflict, VersionConflict

COUNTER_API_TOKEN = os.getenv("COUNTER_API_TOKEN", "counter-internal-token")

# Метрики на default registry: cache-метрики регистрирует counter.cache.
COUNTER_REQUESTS = Counter(
    "counter_requests_total", "Запросы counter-сервиса", ["op", "status"]
)
COUNTER_APPLY_SECONDS = Histogram(
    "counter_apply_seconds", "Время применения batch-команды счётчиков"
)
COUNTER_DUPLICATES = Counter(
    "counter_command_duplicates_total",
    "Повторы команд счётчиков по idempotency_key",
)

# Сколько ключей можно запросить одним batch-чтением (дизайн, раздел 7).
MAX_BATCH_KEYS = 100

app = FastAPI(title="Counter Service")
app.add_middleware(RequestIdMiddleware)


def require_service_token(
    x_service_token: str | None = Header(None, alias="X-Service-Token"),
) -> None:
    """Проверить общий service token; сравнение — hmac.compare_digest."""
    provided = (x_service_token or "").encode("utf-8")
    expected = COUNTER_API_TOKEN.encode("utf-8")
    if not x_service_token or not hmac.compare_digest(provided, expected):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Неверный service token",
        )


router = APIRouter(
    prefix="/v1", dependencies=[Depends(require_service_token)]
)


class Operation(BaseModel):
    namespace: str
    key: str
    delta: int


class ApplyRequest(BaseModel):
    idempotency_key: str = Field(min_length=1, max_length=128)
    operations: list[Operation] = Field(min_length=1, max_length=1000)


class IncrementRequest(BaseModel):
    delta: int
    idempotency_key: str = Field(min_length=1, max_length=128)


class SetRequest(BaseModel):
    value: int
    idempotency_key: str = Field(min_length=1, max_length=128)
    expected_version: int | None = None


def _normalize(normalizer, raw: str) -> str:
    """Нормализовать namespace/key на границе API; ValueError -> 422."""
    try:
        return normalizer(raw)
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, detail=str(exc)
        ) from exc


def _store_call(func):
    """Вызвать store, переведя его исключения в HTTP-коды (дизайн, 7.2)."""
    try:
        return func()
    except IdempotencyConflict as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "error": "idempotency_conflict",
                "idempotency_key": exc.idempotency_key,
            },
        ) from exc
    except VersionConflict as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={"error": "version_conflict", "current": exc.current},
        ) from exc
    except CounterDBUnavailable as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="counter-db недоступна",
        ) from exc
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, detail=str(exc)
        ) from exc


def _apply_command(operations: list[dict], idempotency_key: str) -> dict:
    """Общий путь apply/increment: таймер и метрика повторов."""
    started = time.perf_counter()
    try:
        result = _store_call(lambda: store.apply(operations, idempotency_key))
    finally:
        COUNTER_APPLY_SECONDS.observe(time.perf_counter() - started)
    if result.get("duplicate"):
        COUNTER_DUPLICATES.inc()
    return result


def _canonical_operation(operation: Operation) -> dict:
    return {
        "namespace": _normalize(
            store.normalize_namespace, operation.namespace
        ),
        "key": _normalize(store.normalize_key, operation.key),
        "delta": operation.delta,
    }


@app.middleware("http")
async def track_counter_requests(request: Request, call_next):
    """counter_requests_total{op,status} по имени маршрута /v1."""
    response = await call_next(request)
    if request.url.path.startswith("/v1/"):
        op = getattr(request.scope.get("route"), "name", None)
        if op:
            COUNTER_REQUESTS.labels(
                op=op, status=str(response.status_code)
            ).inc()
    return response


@app.get("/healthz")
def healthz():
    """Liveness без авторизации."""
    return {"status": "ok"}


@app.get("/metrics")
def prometheus_metrics():
    """Метрики Prometheus, включая cache-метрики counter.cache."""
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@router.get("/counters", name="list")
def get_counters(
    namespace: str = Query(...),
    keys: str | None = Query(None),
    prefix: str | None = Query(None),
    limit: int = Query(1000, ge=1, le=1000),
    fresh: bool = Query(False),
):
    """Batch-чтение по keys или листинг по prefix — ровно один селектор.

    fresh=true обходит Redis и читает PostgreSQL (reconciliation).
    """
    if (keys is None) == (prefix is None):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="укажите ровно один из параметров: keys или prefix",
        )
    canonical_namespace = _normalize(store.normalize_namespace, namespace)

    if keys is not None:
        raw_keys = keys.split(",")
        if len(raw_keys) > MAX_BATCH_KEYS:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail=f"keys: не более {MAX_BATCH_KEYS} ключей за запрос",
            )
        canonical_keys = [
            _normalize(store.normalize_key, key) for key in raw_keys
        ]
        items = _store_call(
            lambda: store.get_many(
                canonical_namespace, canonical_keys, use_cache=not fresh
            )
        )
        return {"items": items}

    # Пустой prefix — листинг всего namespace; непустой нормализуется.
    canonical_prefix = (
        "" if prefix == "" else _normalize(store.normalize_key, prefix)
    )
    items = _store_call(
        lambda: store.list_counters(
            canonical_namespace, canonical_prefix, limit
        )
    )
    return {"items": items}


@router.post("/counters/apply", name="apply")
def apply_counters(body: ApplyRequest):
    """Batch инкрементов/декрементов; duplicate наружу не отдаётся."""
    operations = [_canonical_operation(operation) for operation in body.operations]
    result = _apply_command(operations, body.idempotency_key)
    return {"results": result["results"]}


@router.post("/counters/{namespace}/{key}/increment", name="increment")
def increment_counter(
    namespace: str, key: str, body: IncrementRequest
):
    """Удобная обёртка над apply для одного счётчика."""
    operation = {
        "namespace": _normalize(store.normalize_namespace, namespace),
        "key": _normalize(store.normalize_key, key),
        "delta": body.delta,
    }
    result = _apply_command([operation], body.idempotency_key)
    return result["results"][0]


@router.put("/counters/{namespace}/{key}", name="set")
def set_counter(namespace: str, key: str, body: SetRequest):
    """Установка значения (reconciliation) с идемпотентностью и CAS."""
    canonical_namespace = _normalize(store.normalize_namespace, namespace)
    canonical_key = _normalize(store.normalize_key, key)
    return _store_call(
        lambda: store.set_value(
            canonical_namespace,
            canonical_key,
            body.value,
            body.idempotency_key,
            body.expected_version,
        )
    )


@router.get("/counters/{namespace}/{key}", name="get")
def get_counter(
    namespace: str, key: str, fresh: bool = Query(False)
):
    """Одно значение; fresh=true обходит кэш; отсутствующий — value=0."""
    canonical_namespace = _normalize(store.normalize_namespace, namespace)
    canonical_key = _normalize(store.normalize_key, key)
    return _store_call(
        lambda: store.get_one(
            canonical_namespace, canonical_key, use_cache=not fresh
        )
    )


app.include_router(router)
