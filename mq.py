# -*- coding: utf-8 -*-
"""Общая топология RabbitMQ и публикация событий (ДЗ «Онлайн-обновление ленты»).

Топология (идемпотентные объявления, общий для API и воркера):
- exchange  posts      (topic)  — события публикации постов;
- очередь   feed.materialize      ← rk "post.created" — отложенная материализация;
- очередь   feed.fanout           ← rk "post.fanout"  — чанки fan-out селебрити;
- очередь   feed.dead             — DLQ для сообщений, исчерпавших повторы;
- exchange  ws.events  (topic)  — per-user WS-события, rk "post.<user_id>".

API публикует с publisher confirms и mandatory=True: unroutable/неподтверждённое
сообщение — сигнал откатиться на синхронный fan-out, а не тихая потеря.
"""
import json
import logging
import os
import threading

import pika

logger = logging.getLogger("mq")

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://social:social@localhost:5672/")

POSTS_EXCHANGE = "posts"
WS_EXCHANGE = "ws.events"
MATERIALIZE_QUEUE = "feed.materialize"
FANOUT_QUEUE = "feed.fanout"
DEAD_QUEUE = "feed.dead"

RK_POST_CREATED = "post.created"
RK_POST_FANOUT = "post.fanout"


def ws_routing_key(user_id: int) -> str:
    """Routing key WS-события: доставка только подписке этого пользователя."""
    return f"post.{user_id}"


def split_chunks(items: list, size: int) -> list:
    """Нарезка списка на чанки по size (последний может быть короче)."""
    return [items[i:i + size] for i in range(0, len(items), size)]


def ws_payload(post: dict) -> dict:
    """Payload канала /post/feed/posted по asyncapi Otus (UserId — строка)."""
    return {
        "postId": post["id"],
        "postText": post["text"],
        "author_user_id": str(post["author_user_id"]),
    }


def connect(url: str = RABBITMQ_URL) -> pika.BlockingConnection:
    """Новое соединение с брокером с ограниченными таймаутами."""
    params = pika.URLParameters(url)
    params.heartbeat = 30
    params.blocked_connection_timeout = 5
    params.socket_timeout = 5
    return pika.BlockingConnection(params)


def declare_topology(channel) -> None:
    """Объявить exchanges/queues/bindings (идемпотентно)."""
    channel.exchange_declare(exchange=POSTS_EXCHANGE, exchange_type="topic",
                             durable=True)
    channel.exchange_declare(exchange=WS_EXCHANGE, exchange_type="topic",
                             durable=True)
    channel.queue_declare(queue=MATERIALIZE_QUEUE, durable=True)
    channel.queue_bind(queue=MATERIALIZE_QUEUE, exchange=POSTS_EXCHANGE,
                       routing_key=RK_POST_CREATED)
    channel.queue_declare(queue=FANOUT_QUEUE, durable=True)
    channel.queue_bind(queue=FANOUT_QUEUE, exchange=POSTS_EXCHANGE,
                       routing_key=RK_POST_FANOUT)
    channel.queue_declare(queue=DEAD_QUEUE, durable=True)


def publish_json(channel, exchange: str, routing_key: str, payload: dict,
                 mandatory: bool = False, headers: dict | None = None) -> None:
    """Публикация persistent JSON-сообщения."""
    channel.basic_publish(
        exchange=exchange,
        routing_key=routing_key,
        body=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        properties=pika.BasicProperties(
            content_type="application/json", delivery_mode=2, headers=headers,
        ),
        mandatory=mandatory,
    )


def publish_ws_event(channel, post: dict, user_id: int) -> None:
    """Событие для конкретного подписчика в exchange ws.events."""
    publish_json(channel, WS_EXCHANGE, ws_routing_key(user_id), ws_payload(post))


# Потоколокальный канал: обработчики FastAPI живут в threadpool, а
# BlockingConnection не потокобезопасен — по соединению на поток.
_local = threading.local()


def _get_channel():
    """Канал текущего потока с включёнными confirms и объявленной топологией."""
    channel = getattr(_local, "channel", None)
    if channel is not None and channel.is_open:
        return channel
    conn = connect()
    channel = conn.channel()
    channel.confirm_delivery()
    declare_topology(channel)
    _local.conn = conn
    _local.channel = channel
    return channel


def _reset_channel() -> None:
    """Сбросить кэш соединения потока (при любой ошибке брокера)."""
    conn = getattr(_local, "conn", None)
    if conn is not None and conn.is_open:
        try:
            conn.close()
        except pika.exceptions.AMQPError:
            pass
    _local.conn = None
    _local.channel = None


def publish_post_created(post_id: str, text: str, author_user_id: int) -> bool:
    """Событие нового поста в очередь материализации.

    Возвращает True при подтверждённой доставке; False при любой ошибке
    брокера или unroutable — вызывающий код обязан откатиться на sync fan-out.
    Простаивающее кэшированное соединение брокер закрывает по heartbeat:
    первая попытка после паузы может упасть на «свежем» сбросе, поэтому одна
    повторная попытка со свежим соединением, и только потом fallback.
    """
    payload = ws_payload({"id": post_id, "text": text, "author_user_id": author_user_id})
    for attempt in (1, 2):
        try:
            channel = _get_channel()
            publish_json(channel, POSTS_EXCHANGE, RK_POST_CREATED, payload, mandatory=True)
            return True
        except (pika.exceptions.AMQPError, OSError) as exc:
            logger.warning("publish_post_created: попытка %d не удалась (%s)", attempt, exc)
            _reset_channel()
    return False
