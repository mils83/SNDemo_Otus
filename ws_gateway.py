# -*- coding: utf-8 -*-
"""WebSocket-гейтвей ленты (ДЗ «Онлайн-обновление ленты»).

Канал /post/feed/posted по asyncapi Otus: авторизация Bearer JWT (claim uid
обязателен), на каждое соединение — exclusive auto-delete очередь, прибинженная
к exchange ws.events по routing key post.<uid>. События приходят ТОЛЬКО
целевым пользователям; две вкладки — две очереди, обе получают событие;
все соединения отключились — очереди нет, publish молча отбрасывается.

Инстансы не имеют общего состояния — масштабируются docker compose --scale ws=N.
В ответе на handshake — заголовок X-WS-Instance для скриптов замеров.

Запуск: uvicorn ws_gateway:app --host 0.0.0.0 --port 8000 (контейнер ws).
"""
import asyncio
import logging
import os
import socket

import aio_pika
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import Response
from jose import JWTError, jwt
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest

from auth import ALGORITHM, SECRET_KEY
from mq import WS_EXCHANGE, RABBITMQ_URL, ws_routing_key

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("ws_gateway")

WS_ACTIVE = Gauge("ws_active_connections", "Активные WS-соединения (инстанс)", ["instance"])
WS_CONNECTIONS = Counter("ws_connections_total", "Установлено WS-соединений", ["instance"])
WS_EVENTS = Counter("ws_events_sent_total", "WS-событий отправлено в сокеты", ["instance"])
WS_AUTH_FAILURES = Counter("ws_auth_failures_total", "Handshake с битым токеном", ["instance"])

CLOSE_UNAUTHORIZED = 4401
WS_PREFETCH = int(os.getenv("WS_PREFETCH", "100"))

_shared_connection: aio_pika.abc.AbstractRobustConnection | None = None
_shared_conn_lock = asyncio.Lock()


async def get_shared_connection() -> aio_pika.abc.AbstractRobustConnection:
    """Один robust-коннект на процесс: handshake не создаёт AMQP-соединения
    (cold-start сотен сокетов — одно подключение к брокеру). Канал у каждого
    соединения свой: exclusive-очередь живёт с каналом, cancel/close соседей
    не затрагивает; при обрыве aio-pika сам переобъявляет очереди канала."""
    global _shared_connection
    if _shared_connection is None or _shared_connection.is_closed:
        async with _shared_conn_lock:
            if _shared_connection is None or _shared_connection.is_closed:
                _shared_connection = await aio_pika.connect_robust(RABBITMQ_URL)
    return _shared_connection


def instance_name() -> str:
    """Имя инстанса для метрик и заголовка X-WS-Instance."""
    return os.getenv("WS_INSTANCE_NAME") or socket.gethostname()


def decode_token(token: str):
    """uid из JWT или None: без uid подписки нет (fallback username->id в
    гейтвей не тащим, чтобы не тянуть БД в WS-сервис)."""
    if not token:
        return None
    try:
        payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
    except JWTError:
        return None
    uid = payload.get("uid")
    return int(uid) if uid is not None else None


def _bearer_token(websocket: WebSocket) -> str:
    header = websocket.headers.get("authorization", "")
    if header.lower().startswith("bearer "):
        return header[7:].strip()
    return ""


app = FastAPI(title="Social Network WebSocket Gateway")


@app.get("/metrics")
def prometheus_metrics():
    """Метрики инстанса: соединения, отправленные события, auth-отказы."""
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


class _Relay:
    """Жизненный цикл одного WS-соединения: очередь -> сокет."""

    def __init__(self, websocket: WebSocket, uid: int):
        self.websocket = websocket
        self.uid = uid
        self.instance = instance_name()
        self.connection: aio_pika.abc.AbstractRobustConnection | None = None
        self.channel: aio_pika.abc.AbstractChannel | None = None
        self.queue = None
        self.consumer_tag = None

    async def connect_broker(self) -> None:
        self.connection = await get_shared_connection()
        self.channel = await self.connection.channel()
        await self.channel.set_qos(prefetch_count=WS_PREFETCH)
        exchange = await self.channel.declare_exchange(
            WS_EXCHANGE, aio_pika.ExchangeType.TOPIC, durable=True)
        # Очередь на соединение: exclusive (не durable — RabbitMQ запрещает
        # durable+exclusive), удаляется вместе с каналом.
        self.queue = await self.channel.declare_queue(
            exclusive=True, auto_delete=True, durable=False)
        await self.queue.bind(exchange, routing_key=ws_routing_key(self.uid))

    async def _on_message(self, message: aio_pika.abc.AbstractIncomingMessage) -> None:
        """Сообщение брокера -> сокет. Отправка не удалась — событие не
        возвращаем в очередь: клиент отключился, а очереди других вкладок
        свои (каждое соединение получает своё сообщение)."""
        try:
            await self.websocket.send_text(message.body.decode("utf-8"))
            # ack/nack в aio-pika — корутины: без await подтверждение не
            # уходит в брокер, unacked копятся на канале.
            await message.ack()
            WS_EVENTS.labels(instance=self.instance).inc()
        except Exception:
            await message.nack(requeue=False)
            logger.info("сокет %s закрыт, событие не доставлено", self.uid)

    async def run(self) -> None:
        """Очередь уже прибинжена (connect_broker до accept): consume и цикл."""
        WS_CONNECTIONS.labels(instance=self.instance).inc()
        WS_ACTIVE.labels(instance=self.instance).inc()
        try:
            self.consumer_tag = await self.queue.consume(self._on_message)
            # Читаем, пока клиент не отключится (клиент ничего не шлёт,
            # receive_text просто висит и поднимает WebSocketDisconnect).
            while True:
                await self.websocket.receive_text()
        except WebSocketDisconnect:
            pass
        finally:
            WS_ACTIVE.labels(instance=self.instance).dec()
            if self.consumer_tag and self.queue:
                try:
                    await self.queue.cancel(self.consumer_tag)
                except aio_pika.exceptions.AMQPError:
                    pass
            if self.channel and not self.channel.is_closed:
                # Закрываем только СВОЙ канал: коннект общий на процесс.
                await self.channel.close()


CLOSE_BROKER_UNAVAILABLE = 1013  # Try Again Later


@app.websocket("/post/feed/posted")
async def post_feed_posted(websocket: WebSocket):
    uid = decode_token(_bearer_token(websocket))
    if uid is None:
        WS_AUTH_FAILURES.labels(instance=instance_name()).inc()
        await websocket.close(code=CLOSE_UNAUTHORIZED)
        return
    relay = _Relay(websocket, uid)
    try:
        # Очередь и биндинг ДО accept: между "клиент считает себя
        # подписанным" и биндингом нет окна, в которое событие ушло бы
        # в exchange без очереди.
        await relay.connect_broker()
    except aio_pika.exceptions.AMQPException:
        logger.warning("брокер недоступен, handshake отклонён (uid=%s)", uid)
        await websocket.close(code=CLOSE_BROKER_UNAVAILABLE)
        return
    await websocket.accept(headers=[(b"x-ws-instance", relay.instance.encode())])
    logger.info("WS открыт: uid=%d, инстанс=%s", uid, relay.instance)
    await relay.run()


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
