# -*- coding: utf-8 -*-
"""Воркер отложенной материализации ленты (ДЗ «Онлайн-обновление ленты»).

Потребляет:
- feed.materialize ← post.created: перечитывает пост из PostgreSQL (источник
  правды: удалённый пост не воскрешается, текст берётся актуальный), решает —
  fan-out самому или нарезка на чанки для «эффекта Леди Гаги»;
- feed.fanout ← post.fanout: материализует чанк (перепроверяя дружбу) и
  публикует per-user WS-события в ws.events.

Ошибки Redis/брокера — не глотаются (в отличие от best-effort функций API):
nack с повтором через default exchange и счётчиком x-retry, после лимита —
в feed.dead. Гарантия at-least-once, повторные ZADD/события безопасны.

Запуск: python feed_worker.py (контейнер worker в docker-compose).
"""
import functools
import json
import logging
import os
import time

import pika
import redis
from prometheus_client import Counter, Histogram, start_http_server

import mq
import feed_cache
from database import get_db_connection, put_db_connection

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("feed_worker")

FEED_CELEBRITY_THRESHOLD = int(os.getenv("FEED_CELEBRITY_THRESHOLD", "500"))
FEED_CHUNK_SIZE = int(os.getenv("FEED_CHUNK_SIZE", "100"))
MQ_MAX_RETRIES = int(os.getenv("MQ_MAX_RETRIES", "5"))
FEED_WORKER_PREFETCH = int(os.getenv("FEED_WORKER_PREFETCH", "10"))
WORKER_METRICS_PORT = int(os.getenv("WORKER_METRICS_PORT", "9101"))

# Метрики (дашборд Grafana «Online feed»).
POSTS_PROCESSED = Counter("feed_posts_processed_total", "Обработано постов (fan-out выполнен)")
FANOUT_CHUNKS = Counter("feed_fanout_chunks_total", "Опубликовано задач-чанков fan-out")
MATERIALIZE_SECONDS = Histogram("feed_materialize_seconds", "Время материализации чанка в Redis")
REDIS_ERRORS = Counter("feed_redis_errors_total", "Ошибки Redis в воркере")
WS_EVENTS = Counter("feed_ws_events_published_total", "Опубликовано WS-событий (per-user)")
RETRIES = Counter("feed_retries_total", "Повторы обработки сообщений")
DEAD = Counter("feed_dead_total", "Сообщения, отправленные в DLQ")

POST_SQL = "SELECT id::text, text, author_user_id, seq FROM posts WHERE id = %s"


def chunking_needed(friend_count: int, threshold: int) -> bool:
    """Порог «Леди Гаги»: больше threshold друзей — fan-out через чанки."""
    return friend_count > threshold


def _load_post(cursor, post_id: str) -> dict | None:
    """Пост из БД или None, если удалён (поздний create не воскрешает пост)."""
    cursor.execute(POST_SQL, (post_id,))
    row = cursor.fetchone()
    return dict(row) if row else None


def _db() -> tuple:
    """Соединение + курсор воркера (пул database.py, RealDictCursor)."""
    conn = get_db_connection()
    return conn, conn.cursor()


def _materialize_and_notify(channel, post: dict, friend_ids: list) -> None:
    """Ленты чанка в Redis + WS-событие каждому другу (warm-key-only)."""
    with MATERIALIZE_SECONDS.time():
        feed_cache.materialize_post(post, friend_ids)
    for user_id in friend_ids:
        mq.publish_ws_event(channel, post, user_id)
    WS_EVENTS.inc(len(friend_ids))
    POSTS_PROCESSED.inc()


def handle_materialize(channel, method, properties, body, queue_name: str) -> None:
    """Новое событие поста: fan-out самому или нарезка на чанки."""
    conn = None
    try:
        event = json.loads(body)  # в try: не-JSON poison не должен рушить цикл
        conn, cursor = _db()
        post = _load_post(cursor, event["postId"])
        if post is None:
            channel.basic_ack(delivery_tag=method.delivery_tag)
            return
        cursor.execute("SELECT friend_id FROM friends WHERE user_id = %s", (post["author_user_id"],))
        friend_ids = [r["friend_id"] for r in cursor.fetchall()]
        if chunking_needed(len(friend_ids), FEED_CELEBRITY_THRESHOLD):
            chunks = mq.split_chunks(friend_ids, FEED_CHUNK_SIZE)
            for chunk in chunks:
                mq.publish_json(channel, mq.POSTS_EXCHANGE, mq.RK_POST_FANOUT, {
                    "postId": event["postId"],
                    "postText": post["text"],
                    "author_user_id": post["author_user_id"],
                    "seq": post["seq"],
                    "friendIds": chunk,
                })
            FANOUT_CHUNKS.inc(len(chunks))
            logger.info("пост %s: %d друзей -> %d чанков", event["postId"], len(friend_ids), len(chunks))
        else:
            _materialize_and_notify(channel, post, friend_ids)
            logger.info("пост %s: fan-out в %d лент", event["postId"], len(friend_ids))
        channel.basic_ack(delivery_tag=method.delivery_tag)
    except Exception as exc:  # включая неожиданные ошибки: poison message
        # не должен крутиться crash-loop'ом — повтор/лимит/DLQ решают.
        _retry_or_dead(channel, method, properties, body, queue_name, exc)
    finally:
        if conn is not None:
            put_db_connection(conn)


def handle_fanout(channel, method, properties, body, queue_name: str) -> None:
    """Чанк fan-out: перепроверка дружбы, материализация, WS-события."""
    conn = None
    try:
        event = json.loads(body)  # в try: не-JSON poison не должен рушить цикл
        conn, cursor = _db()
        post = _load_post(cursor, event["postId"])
        if post is None:
            channel.basic_ack(delivery_tag=method.delivery_tag)
            return
        # Дружба могла прекратиться, пока сообщение лежало в очереди.
        cursor.execute(
            "SELECT user_id FROM friends WHERE user_id = ANY(%s) AND friend_id = %s",
            ([int(u) for u in event["friendIds"]], post["author_user_id"]),
        )
        friend_ids = [r["user_id"] for r in cursor.fetchall()]
        if friend_ids:
            _materialize_and_notify(channel, post, friend_ids)
        channel.basic_ack(delivery_tag=method.delivery_tag)
    except Exception as exc:
        _retry_or_dead(channel, method, properties, body, queue_name, exc)
    finally:
        if conn is not None:
            put_db_connection(conn)


def _retry_or_dead(channel, method, properties, body, queue: str, error: Exception) -> None:
    """Повтор через default exchange со счётчиком; после лимита — в DLQ.

    Тело пересылается КАК ЕСТЬ (байтами): оно может быть не-JSON, повторная
    перекодировка не нужна и может сама упасть."""
    headers = dict(properties.headers or {})
    retry = int(headers.get("x-retry", 0))
    headers["x-retry"] = retry + 1
    if retry >= MQ_MAX_RETRIES:
        target, counter = mq.DEAD_QUEUE, DEAD
        log = logger.error
    else:
        target, counter = queue, RETRIES
        log = logger.warning
    try:
        channel.basic_publish(
            exchange="",
            routing_key=target,
            body=body,
            properties=pika.BasicProperties(delivery_mode=2, headers=headers),
        )
        channel.basic_ack(delivery_tag=method.delivery_tag)
        counter.inc()
        log("%s из %s (повтор %d/%d): %s",
            "в DLQ" if retry >= MQ_MAX_RETRIES else "повтор", queue,
            retry + 1, MQ_MAX_RETRIES, error)
    except pika.exceptions.AMQPError:
        # Брокер недоступен: не ack, сообщение вернётся при переподключении,
        # retry-бюджет не тратится.
        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)


def main() -> None:
    start_http_server(WORKER_METRICS_PORT)
    backoff = 1
    while True:
        try:
            conn = mq.connect()
            channel = conn.channel()
            channel.basic_qos(prefetch_count=FEED_WORKER_PREFETCH)
            mq.declare_topology(channel)
            # queue_name передаётся в обработчик, чтобы повторы уходили
            # в исходную очередь (method.routing_key — это ключ публикации,
            # а не имя очереди).
            channel.basic_consume(
                queue=mq.MATERIALIZE_QUEUE,
                on_message_callback=functools.partial(
                    handle_materialize, queue_name=mq.MATERIALIZE_QUEUE),
                auto_ack=False,
            )
            channel.basic_consume(
                queue=mq.FANOUT_QUEUE,
                on_message_callback=functools.partial(
                    handle_fanout, queue_name=mq.FANOUT_QUEUE),
                auto_ack=False,
            )
            logger.info("воркер запущен: порог=%d, чанк=%d, prefetch=%d",
                        FEED_CELEBRITY_THRESHOLD, FEED_CHUNK_SIZE, FEED_WORKER_PREFETCH)
            channel.start_consuming()
            # Дожили до завершения цикла потребления — сбрасываем backoff.
            backoff = 1
        except pika.exceptions.AMQPError as exc:
            logger.warning("брокер недоступен (%s), переподключение через %d c", exc, backoff)
            time.sleep(backoff)
            backoff = min(backoff * 2, 30)
        except Exception:
            logger.exception("неожиданная ошибка, перезапуск цикла")
            time.sleep(backoff)
            backoff = min(backoff * 2, 30)


if __name__ == "__main__":
    main()
