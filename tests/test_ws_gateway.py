# -*- coding: utf-8 -*-
"""Юнит-тесты WS-гейтвея (ДЗ «Онлайн-обновление ленты»).

Токен без claim uid или битый — подписки нет; интеграционные сценарии
рукопожатия/доставки — в scripts/verify_ws.py (на стенде).
"""
from auth import create_access_token


def test_decode_token_ok():
    from ws_gateway import decode_token
    assert decode_token(create_access_token({"sub": "u", "uid": 7})) == 7


def test_decode_token_without_uid():
    from ws_gateway import decode_token
    assert decode_token(create_access_token({"sub": "u"})) is None


def test_decode_token_garbage():
    from ws_gateway import decode_token
    assert decode_token("not-a-jwt") is None


def test_decode_token_expired():
    """Токен с истёкшим exp не допускается до подписки (Review Focus 5)."""
    from datetime import datetime, timedelta, timezone

    from auth import ALGORITHM, SECRET_KEY
    from jose import jwt
    from ws_gateway import decode_token

    expired = jwt.encode(
        {"sub": "u", "uid": 7, "exp": datetime.now(timezone.utc) - timedelta(minutes=1)},
        SECRET_KEY, algorithm=ALGORITHM,
    )
    assert decode_token(expired) is None


class _FakeWS:
    def __init__(self):
        self.sent = []

    async def send_text(self, text):
        self.sent.append(text)


class _FakeMessage:
    body = b'{"postId": "p"}'

    def __init__(self):
        self.acked = None

    async def ack(self):
        self.acked = True

    async def nack(self, requeue):
        self.acked = False


def test_on_message_awaits_ack():
    """aio-pika ack/nack — корутины: не-awaited вызов не подтверждает
    сообщение (unacked копятся в брокере, RuntimeWarning на каждое событие)."""
    import asyncio

    from ws_gateway import _Relay

    relay = _Relay(_FakeWS(), 7)
    message = _FakeMessage()
    # _on_message должен дождаться ack: если внутри нет await,
    # отправка подтверждения не происходит и поле не выставится.
    asyncio.run(relay._on_message(message))
    assert message.acked is True
