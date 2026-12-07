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
