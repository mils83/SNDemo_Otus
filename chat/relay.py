# -*- coding: utf-8 -*-
"""Relay outbox → counter: доставка событий unread из Tarantool в сервис.

Отдельный процесс (`python -m chat.relay`, compose-сервис counter-relay).
Читает pending-строки `counter_outbox` с обоих узлов Tarantool и вызывает
`POST /v1/counters/apply` counter-сервиса с `idempotency_key = event_key`.
Успех → `sent`; retryable-ошибка (сеть/5xx, а также 401/403/429) → `pending`
с экспоненциальным backoff; прочие 4xx или исчерпание попыток → `failed`
(DLQ). Повтор после crash между apply и отметкой безопасен: counter
дедуплицирует по ключу.

Масштабирование relay (несколько экземпляров) — не-цель: в проде нужны
партиционирование или лизы. Метрики — на :9101 (healthcheck и Prometheus).
"""
import json
import logging
import os
import random
import signal
import time

from prometheus_client import Counter, Gauge, start_http_server

import counter_client
from chat import store
from chat.store import BackendUnavailable
from counter_client import CounterRejected, CounterUnavailable

logger = logging.getLogger("chat.relay")

COUNTER_RELAY_POLL = float(os.getenv("COUNTER_RELAY_POLL", "0.5"))
COUNTER_RELAY_BATCH = int(os.getenv("COUNTER_RELAY_BATCH", "50"))
COUNTER_RELAY_MAX_ATTEMPTS = int(os.getenv("COUNTER_RELAY_MAX_ATTEMPTS", "20"))
COUNTER_RELAY_METRICS_PORT = int(os.getenv("COUNTER_RELAY_METRICS_PORT", "9101"))

# Backoff по номеру попытки: 1, 2, 4, 8, 16, 30 c; jitter добавляется при
# планировании, чтобы ретраи разных relay не били в counter одновременно.
BACKOFF_STEPS = (1, 2, 4, 8, 16, 30)

OUTBOX_PENDING = Gauge(
    "counter_outbox_pending", "Pending-строки counter_outbox по узлам",
    ["node"])
OUTBOX_PROCESSED = Counter(
    "counter_outbox_processed_total", "Успешно доставленные события outbox")
OUTBOX_ERRORS = Counter(
    "counter_outbox_errors_total", "Retryable-ошибки доставки outbox")
OUTBOX_FAILED = Counter(
    "counter_outbox_failed", "События outbox, отправленные в DLQ (failed)")


def backoff(attempts: int) -> int:
    """Задержка перед повтором для номера попытки (1-based), потолок 30 с."""
    index = min(max(attempts, 1) - 1, len(BACKOFF_STEPS) - 1)
    return BACKOFF_STEPS[index]


def _retry_at(attempts: int) -> int:
    """Абсолютное время следующей попытки: backoff + jitter до 1 секунды."""
    return int(time.time() + backoff(attempts) + random.uniform(0, 1))


def _parse_payload(raw):
    """payload outbox — JSON-строка (допускаем уже разобранный dict)."""
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode("utf-8", errors="replace")
    if isinstance(raw, str):
        return json.loads(raw)
    return raw


def _mark(node_index: int, row_id: int, status: str, attempts: int,
          next_attempt_at: int, last_error: str = "") -> None:
    store.outbox_mark(
        node_index, row_id, status, attempts, next_attempt_at, last_error)


def _fail(node_index: int, row_id: int, attempts: int, error: str) -> None:
    """Строка в DLQ: больше не выбирается, разбор вручную/сверкой."""
    OUTBOX_FAILED.inc()
    _mark(node_index, row_id, "failed", attempts, 0, error)


def _retry(node_index: int, row_id: int, attempts: int, error: str) -> None:
    """Повторить позже с backoff: строка остаётся pending."""
    next_attempt_at = _retry_at(attempts)
    OUTBOX_ERRORS.inc()
    _mark(node_index, row_id, "pending", attempts, next_attempt_at, error)


def _process_row(node_index: int, row: dict) -> int:
    """Обработать одну строку; 1 — доставлено, 0 — нет (retry/failed)."""
    row_id = int(row["id"])
    attempts = int(row.get("attempts", 0)) + 1
    try:
        payload = _parse_payload(row.get("payload"))
    except (TypeError, ValueError) as exc:
        logger.warning("outbox %s/%s: битый payload: %s",
                       node_index, row_id, exc)
        _fail(node_index, row_id, attempts, f"bad payload: {exc}")
        return 0
    operations = payload.get("operations") if isinstance(payload, dict) else None
    if not isinstance(operations, list) or not operations:
        logger.warning("outbox %s/%s: payload без operations", node_index, row_id)
        _fail(node_index, row_id, attempts, "payload without operations")
        return 0
    # idempotency_key события — event_key строки; payload-копия нужна лишь
    # как fallback для старых/ручных строк.
    event_key = row.get("event_key") or payload.get("idempotency_key") or ""
    if not event_key:
        _fail(node_index, row_id, attempts, "missing event_key")
        return 0

    try:
        counter_client.apply(operations, event_key)
    except CounterRejected as exc:
        # 401/403/429 — временные причины (токен/квота/лимит): повторяем с
        # backoff, как сетевые ошибки. Прочие 4xx (409 idempotency conflict,
        # 422) повтором не лечатся — DLQ.
        if exc.status_code in (401, 403, 429):
            if attempts >= COUNTER_RELAY_MAX_ATTEMPTS:
                logger.error("outbox %s/%s: попытки исчерпаны (%d): %s",
                             node_index, row_id, attempts, exc)
                _fail(node_index, row_id, attempts, str(exc))
                return 0
            logger.warning("outbox %s/%s: counter отклонил временно "
                           "(HTTP %s), повтор с backoff (попытка %d/%d)",
                           node_index, row_id, exc.status_code, attempts,
                           COUNTER_RELAY_MAX_ATTEMPTS)
            _retry(node_index, row_id, attempts, str(exc))
            return 0
        logger.error("outbox %s/%s отклонён counter: %s",
                     node_index, row_id, exc)
        _fail(node_index, row_id, attempts, str(exc))
        return 0
    except CounterUnavailable as exc:
        if attempts >= COUNTER_RELAY_MAX_ATTEMPTS:
            logger.error("outbox %s/%s: попытки исчерпаны (%d): %s",
                         node_index, row_id, attempts, exc)
            _fail(node_index, row_id, attempts, str(exc))
            return 0
        logger.warning("outbox %s/%s: counter недоступен (%s), повтор с "
                       "backoff (попытка %d/%d)",
                       node_index, row_id, exc, attempts,
                       COUNTER_RELAY_MAX_ATTEMPTS)
        _retry(node_index, row_id, attempts, str(exc))
        return 0

    _mark(node_index, row_id, "sent", attempts, 0, "")
    OUTBOX_PROCESSED.inc()
    return 1


def process_pending(node_index: int, limit: int = 50) -> int:
    """Доставить pending-строки узла; вернуть число успешно отправленных.

    Ошибка сети до узла поднимается как BackendUnavailable — её ловит цикл
    main и переходит к следующему узлу, чтобы падение одного шарда не
    останавливало relay целиком.
    """
    rows = store.outbox_pending(node_index, limit)
    processed = 0
    for row in rows:
        try:
            processed += _process_row(node_index, row)
        except BackendUnavailable:
            # Узел умер посреди пачки: остальные строки этого узла тоже
            # недоступны, цикл main обработает следующий узел.
            OUTBOX_ERRORS.inc()
            raise
        except Exception as exc:
            # Неожиданная ошибка одной строки не должна ронять пачку и не
            # должна крутиться hot-loop: attempts+1 и backoff, как у retry.
            logger.exception("outbox %s/%s: неожиданная ошибка",
                             node_index, row.get("id"))
            row_id = int(row.get("id", 0))
            attempts = int(row.get("attempts", 0)) + 1
            error = f"unexpected: {exc}"
            try:
                if attempts >= COUNTER_RELAY_MAX_ATTEMPTS:
                    _fail(node_index, row_id, attempts, error)
                else:
                    _retry(node_index, row_id, attempts, error)
            except Exception:
                logger.exception(
                    "outbox %s/%s: не удалось запланировать повтор",
                    node_index, row_id)
    return processed


def _update_pending_gauges() -> None:
    """Gauge отставания по узлам; ошибки метрик не мешают доставке."""
    for node_index in range(len(store.NODES)):
        try:
            count = store.outbox_pending_count(node_index)
        except Exception as exc:
            logger.debug("pending_count узла %s: %s", node_index, exc)
            continue
        OUTBOX_PENDING.labels(node=str(node_index)).set(count)


def _exit_on_signal(signum, frame):
    logger.info("получен сигнал %s, завершение relay", signum)
    raise SystemExit(0)


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    # httpx логирует каждый HTTP-запрос на INFO: для relay это шум на каждое
    # событие, ошибки клиента и так видны по нашим warning/error.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    start_http_server(COUNTER_RELAY_METRICS_PORT)
    signal.signal(signal.SIGTERM, _exit_on_signal)
    logger.info("relay запущен: poll=%.2fs batch=%d max_attempts=%d metrics=:%d",
                COUNTER_RELAY_POLL, COUNTER_RELAY_BATCH,
                COUNTER_RELAY_MAX_ATTEMPTS, COUNTER_RELAY_METRICS_PORT)
    warned_backend = False
    try:
        while True:
            backend = store.backend()
            if backend != "tarantool":
                if not warned_backend:
                    logger.warning(
                        "DIALOGS_BACKEND=%s: relay ждёт tarantool", backend)
                    warned_backend = True
                time.sleep(COUNTER_RELAY_POLL)
                continue
            warned_backend = False
            for node_index in range(len(store.NODES)):
                try:
                    processed = process_pending(
                        node_index, COUNTER_RELAY_BATCH)
                except Exception as exc:
                    OUTBOX_ERRORS.inc()
                    logger.warning("узел %d недоступен, пропуск: %s",
                                   node_index, exc)
                    continue
                if processed:
                    logger.info("узел %d: доставлено %d событий",
                                node_index, processed)
            _update_pending_gauges()
            time.sleep(COUNTER_RELAY_POLL)
    except (KeyboardInterrupt, SystemExit):
        logger.info("relay остановлен")


if __name__ == "__main__":
    main()
