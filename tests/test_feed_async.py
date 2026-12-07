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


def test_publish_post_created_retries_after_stale_connection(monkeypatch):
    import pika
    import mq

    class FakeChannel:
        is_open = True

        def basic_publish(self, *args, **kwargs):
            FakeChannel.published += 1

    FakeChannel.published = 0
    attempts = {"n": 0}

    def fake_channel():
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise pika.exceptions.StreamLostError("reset")
        return FakeChannel()

    monkeypatch.setattr(mq, "_get_channel", fake_channel)
    assert mq.publish_post_created("p", "t", 1) is True
    assert FakeChannel.published == 1


def test_materialize_post_raises_redis_error(monkeypatch):
    import redis
    import feed_cache

    class Boom:
        def set(self, *args, **kwargs):
            raise redis.RedisError("down")

    monkeypatch.setattr(feed_cache, "get_redis", lambda: Boom())
    try:
        feed_cache.materialize_post({"id": "p", "text": "t", "author_user_id": "1", "seq": 1}, [2])
    except redis.RedisError:
        pass
    else:
        raise AssertionError("RedisError должен пробрасываться, а не подавляться")


def test_materialize_post_caches_string_author(monkeypatch):
    import json

    import feed_cache

    captured = {}

    class FakeRedis:
        def set(self, key, value):
            captured[key] = value

    monkeypatch.setattr(feed_cache, "get_redis", lambda: FakeRedis())
    monkeypatch.setattr(feed_cache, "_zadd_warm",
                        lambda keys, members: captured.setdefault("zadd", (keys, members)))
    feed_cache.materialize_post({"id": "p", "text": "t", "author_user_id": 129, "seq": 5}, [1])
    body = json.loads(captured["post:p"])
    assert body == {"id": "p", "text": "t", "author_user_id": "129"}, \
        "тело поста в кэше должно быть в API-формате (author_user_id строкой)"
    assert captured["zadd"] == (["feed:1"], {"p": 5})


class _FakeCursor:
    def __init__(self):
        self.executed = []

    def execute(self, sql, params=()):
        self.executed.append((sql, params))

    def fetchall(self):
        return [{"friend_id": 2}, {"friend_id": 3}]


def test_publish_or_fanout_queued(monkeypatch):
    import main
    calls = []
    monkeypatch.setattr(main.mq, "publish_post_created", lambda *args: True)
    monkeypatch.setattr(main.feed_cache, "cache_post", lambda p: calls.append("cache"))
    main.publish_or_fanout(_FakeCursor(), {"id": "p", "text": "t", "author_user_id": 1}, 10)
    assert calls == []


def test_publish_or_fanout_fallback(monkeypatch):
    import main
    calls = []
    monkeypatch.setattr(main.mq, "publish_post_created", lambda *args: False)
    monkeypatch.setattr(main.feed_cache, "cache_post", lambda p: calls.append(("cache", p["id"])))
    monkeypatch.setattr(main.feed_cache, "fanout_post",
                        lambda pid, seq, ids: calls.append(("fanout", pid, ids)))
    cur = _FakeCursor()
    main.publish_or_fanout(cur, {"id": "p", "text": "t", "author_user_id": 1}, 10)
    assert ("cache", "p") in calls and ("fanout", "p", [2, 3]) in calls
    assert cur.executed, "fallback должен прочитать друзей из БД"


def test_publish_or_fanout_fallback_caches_string_author(monkeypatch):
    """Fallback-ветка (брокер недоступен) обязана кэшировать тело в API-формате:
    author_user_id строкой, иначе GET /post/get отдаёт 500 (pydantic не приводит
    int -> str). Зеркало test_materialize_post_caches_string_author."""
    import json

    import main

    captured = {}
    monkeypatch.setattr(main.mq, "publish_post_created", lambda *args: False)
    monkeypatch.setattr(main.feed_cache, "cache_post", lambda p: captured.update(p))
    monkeypatch.setattr(main.feed_cache, "fanout_post", lambda *args: None)
    main.publish_or_fanout(_FakeCursor(), {"id": "p", "text": "t", "author_user_id": 129}, 10)
    assert captured == {"id": "p", "text": "t", "author_user_id": "129"}, captured


def test_chunking_needed():
    from feed_worker import chunking_needed
    assert chunking_needed(500, 500) is False
    assert chunking_needed(501, 500) is True


def test_retry_or_dead_retries_with_counter(monkeypatch):
    import feed_worker

    published, acked = [], []

    class FakeProps:
        def __init__(self, headers=None, **kwargs):
            self.headers = headers or {}

    class FakeChannel:
        def basic_publish(self, exchange, routing_key, body, properties):
            published.append((exchange, routing_key, body, properties.headers))

        def basic_ack(self, delivery_tag):
            acked.append(delivery_tag)

        def basic_nack(self, *args, **kwargs):
            raise AssertionError("не должен nack при повторе")

    monkeypatch.setattr(feed_worker.pika, "BasicProperties", FakeProps)
    props = type("P", (), {"headers": {"x-retry": 0}})()
    method = type("M", (), {"delivery_tag": 1, "routing_key": "feed.fanout"})()
    feed_worker._retry_or_dead(FakeChannel(), method, props, b'{"x":1}', "feed.fanout", Exception("boom"))
    assert published == [("", "feed.fanout", b'{"x":1}', {"x-retry": 1})], published
    assert acked == [1]


def test_retry_or_dead_sends_to_dlq_after_limit(monkeypatch):
    import feed_worker

    published, acked = [], []

    class FakeProps:
        def __init__(self, headers=None, **kwargs):
            self.headers = headers or {}

    class FakeChannel:
        def basic_publish(self, exchange, routing_key, body, properties):
            published.append((exchange, routing_key, body, properties.headers))

        def basic_ack(self, delivery_tag):
            acked.append(delivery_tag)

    monkeypatch.setattr(feed_worker.pika, "BasicProperties", FakeProps)
    props = type("P", (), {"headers": {"x-retry": 5}})()
    method = type("M", (), {"delivery_tag": 2, "routing_key": "feed.fanout"})()
    feed_worker._retry_or_dead(FakeChannel(), method, props, b'{"x":1}', "feed.fanout", Exception("boom"))
    assert published == [("", feed_worker.mq.DEAD_QUEUE, b'{"x":1}', {"x-retry": 6})], published
    assert acked == [2]


def test_handle_fanout_non_json_body_goes_to_retry(monkeypatch):
    """Не-JSON poison-сообщение не должно ронять start_consuming (crash-loop
    с вечной redelivery): оно обязано пройти через retry/DLQ как любое другое,
    причём тело пересылается байтами без перекодировки."""
    import feed_worker

    published, acked = [], []

    class FakeProps:
        def __init__(self, headers=None, **kwargs):
            self.headers = headers or {}

    class FakeChannel:
        def basic_publish(self, exchange, routing_key, body, properties):
            published.append((exchange, routing_key, body, properties.headers))

        def basic_ack(self, delivery_tag):
            acked.append(delivery_tag)

    monkeypatch.setattr(feed_worker.pika, "BasicProperties", FakeProps)
    props = type("P", (), {"headers": None})()
    method = type("M", (), {"delivery_tag": 3, "routing_key": "feed.fanout"})()
    feed_worker.handle_fanout(FakeChannel(), method, props, b"not-json", "feed.fanout")
    assert published == [("", "feed.fanout", b"not-json", {"x-retry": 1})], published
    assert acked == [3]
