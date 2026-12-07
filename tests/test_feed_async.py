# -*- coding: utf-8 -*-
"""Юнит-тесты асинхронной ленты (ДЗ «Онлайн-обновление ленты»).

Чистые функции и граничные случаи без брокера/БД/Redis; интеграционные
сценарии — в scripts/verify_ws.py и scripts/verify_feed.py (на стенде).
"""
from mq import ws_payload, split_chunks, ws_routing_key


def test_ws_routing_key():
    assert ws_routing_key(42) == "post.42"


def test_split_chunks_even_and_remainder():
    assert split_chunks([1, 2, 3, 4, 5], 2) == [[1, 2], [3, 4], [5]]


def test_split_chunks_empty():
    assert split_chunks([], 100) == []


def test_ws_payload_asyncapi_shape():
    assert ws_payload({"id": "p-1", "text": "hi", "author_user_id": 7}) == {
        "postId": "p-1", "postText": "hi", "author_user_id": "7"
    }


def test_publish_post_created_false_when_broker_unreachable(monkeypatch):
    import pika
    import mq

    def boom(*args, **kwargs):
        raise pika.exceptions.AMQPConnectionError("no broker")

    monkeypatch.setattr(mq, "_get_channel", boom)
    assert mq.publish_post_created("p", "t", 1) is False
