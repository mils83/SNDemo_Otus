# -*- coding: utf-8 -*-
"""Redis-кэш ленты постов друзей (ДЗ «Лента постов от друзей»).

Лента на пользователя — ZSET feed:{user_id} (member = post_id, score = seq),
обрезается до FEED_LIMIT последних постов. Тело поста — STRING post:{id}
с JSON {id, text, author_user_id}. Источник правды — PostgreSQL.

Все Redis-операции best-effort: RedisError логируется и не роняет запрос,
лента деградирует до SQL-fallback (sql_feed).

Fan-out трогает только «тёплые» ключи лент (проверка EXISTS атомарно с ZADD
в Lua): холодная лента целиком перестраивается из БД при следующем чтении.
Частичная запись в холодный ключ создала бы ленту, которая выглядит полной
и больше никогда не перестроится лениво.
"""
import json
import logging
import os
import threading

import redis

logger = logging.getLogger("feed_cache")

FEED_LIMIT = 1000
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

_redis_client = None
_redis_lock = threading.Lock()

# Лента друзей: посты авторов, с которыми есть строка в friends.
# Порядок — seq DESC (монотонный BIGSERIAL), лимит — последние FEED_LIMIT.
FEED_SQL = """
    SELECT p.id::text, p.text, p.author_user_id, p.seq
    FROM posts p JOIN friends f ON f.friend_id = p.author_user_id
    WHERE f.user_id = %s
    ORDER BY p.seq DESC
"""

# ZADD только в существующие ключи + обрезка до limit.
# KEYS — ключи лент, ARGV — [limit, member1, score1, member2, score2, ...].
_ZADD_WARM_LUA = """
local limit = tonumber(ARGV[1])
for i, key in ipairs(KEYS) do
    if redis.call('EXISTS', key) == 1 then
        for j = 2, #ARGV, 2 do
            redis.call('ZADD', key, ARGV[j + 1], ARGV[j])
        end
        redis.call('ZREMRANGEBYRANK', key, 0, -(limit + 1))
    end
end
return 1
"""


# Чтение страницы ленты одним RTT: EXISTS + ZREVRANGE + MGET тел на сервере.
# KEYS[1] — ключ ленты, ARGV — offset, limit.
# Ответ: nil — ключа нет (нужна перестройка); [] — страница пуста;
# иначе {ids, raws} (raws содержит false для промахов тел).
_READ_FEED_LUA = """
if redis.call('EXISTS', KEYS[1]) == 0 then return nil end
local ids = redis.call('ZREVRANGE', KEYS[1], tonumber(ARGV[1]), tonumber(ARGV[1]) + tonumber(ARGV[2]) - 1)
if #ids == 0 then return {} end
local keys = {}
for i, id in ipairs(ids) do keys[i] = 'post:' .. id end
return {ids, redis.call('MGET', unpack(keys))}
"""


def get_redis() -> redis.Redis:
    """Ленивый синглтон клиента (стиль database.py)."""
    global _redis_client
    with _redis_lock:
        if _redis_client is None:
            _redis_client = redis.Redis.from_url(
                REDIS_URL, decode_responses=True,
                socket_connect_timeout=1, socket_timeout=1,
            )
    return _redis_client


def _post_key(post_id: str) -> str:
    return f"post:{post_id}"


def _feed_key(user_id: int) -> str:
    return f"feed:{user_id}"


def _row_to_post(row) -> dict:
    """Строка БД -> API-формат поста (author_user_id строкой, как в спеке)."""
    return {"id": row['id'], "text": row['text'],
            "author_user_id": str(row['author_user_id'])}


def cache_post(post: dict) -> None:
    try:
        get_redis().set(_post_key(post['id']), json.dumps(post, ensure_ascii=False))
    except redis.RedisError:
        logger.warning("cache_post: Redis недоступен, пост %s не закэширован", post['id'])


def get_cached_post(post_id: str):
    try:
        raw = get_redis().get(_post_key(post_id))
    except redis.RedisError:
        return None
    return json.loads(raw) if raw else None


def delete_cached_post(post_id: str) -> None:
    try:
        get_redis().delete(_post_key(post_id))
    except redis.RedisError:
        logger.warning("delete_cached_post: Redis недоступен, ключ %s не удалён", post_id)


def _zadd_warm(keys: list, members: dict) -> None:
    """members = {post_id: seq}; атомарно только в существующие ключи."""
    if not keys or not members:
        return
    argv = [FEED_LIMIT]
    for post_id, seq in members.items():
        argv.extend([post_id, seq])
    get_redis().register_script(_ZADD_WARM_LUA)(keys=keys, args=argv)


def fanout_post(post_id: str, seq: int, friend_ids: list) -> None:
    """Рассылка нового поста в ленты друзей (только тёплые ключи)."""
    if not friend_ids:
        return
    try:
        _zadd_warm([_feed_key(u) for u in friend_ids], {post_id: seq})
    except redis.RedisError:
        logger.warning("fanout_post: Redis недоступен, пост %s не разослан", post_id)


def materialize_post(post: dict, friend_ids: list) -> None:
    """Материализация поста в ленты для воркера очереди (в отличие от
    best-effort fanout_post ОШИБКИ ПРОБРАСЫВАЮТСЯ: warm-ключ, пропустивший
    пост, сам не перестроится — ленивое чтение срабатывает только при
    отсутствии ключа). post должен содержать seq (воркер берёт его из БД).
    Тело кэшируется в API-формате (_row_to_post: author_user_id строкой)."""
    if not friend_ids:
        return
    body = _row_to_post(post)
    get_redis().set(_post_key(body['id']), json.dumps(body, ensure_ascii=False))
    _zadd_warm([_feed_key(u) for u in friend_ids], {body['id']: post['seq']})


def remove_post_from_feeds(conn, post_id: str, friend_ids: list) -> None:
    """ZREM не создаёт ключ — проверка тёплого ключа не нужна.
    Если лента была полной (1000), после удаления в неё должен подняться
    1001-й пост — перестраиваем такую ленту из БД."""
    if not friend_ids:
        return
    try:
        r = get_redis()
        pipe = r.pipeline()
        for u in friend_ids:
            pipe.zcard(_feed_key(u))
        cards = pipe.execute()
        pipe = r.pipeline()
        for u in friend_ids:
            pipe.zrem(_feed_key(u), post_id)
        pipe.execute()
        for u, card in zip(friend_ids, cards):
            if card >= FEED_LIMIT:
                rebuild_feed(conn, u)
    except redis.RedisError:
        logger.warning("remove_post_from_feeds: Redis недоступен, пост %s не убран из лент", post_id)


def _author_posts(conn, author_id: int) -> list:
    """Последние FEED_LIMIT постов автора (индекс idx_posts_author_seq)."""
    cursor = conn.cursor()
    try:
        cursor.execute(
            "SELECT id::text, text, author_user_id, seq FROM posts "
            "WHERE author_user_id = %s ORDER BY seq DESC LIMIT %s",
            (author_id, FEED_LIMIT)
        )
        return cursor.fetchall()
    finally:
        cursor.close()


def backfill_friend_feed(conn, user_id: int, friend_id: int) -> None:
    """После добавления друга: его последние 1000 постов в мою тёплую ленту."""
    rows = _author_posts(conn, friend_id)
    if not rows:
        return
    try:
        pipe = get_redis().pipeline()
        for row in rows:
            post = _row_to_post(row)
            pipe.set(_post_key(post['id']), json.dumps(post, ensure_ascii=False))
        pipe.execute()
        _zadd_warm([_feed_key(user_id)], {r['id']: r['seq'] for r in rows})
    except redis.RedisError:
        logger.warning("backfill_friend_feed: Redis недоступен, лента %s не дополнена", user_id)


def remove_friend_posts(conn, user_id: int, friend_id: int) -> None:
    """После удаления друга: его посты из моей ленты. В ленте <= 1000 постов
    всего, поэтому посты автора в ней — подмножество его последних 1000.
    Если лента была полной, вытесненные посты оставшихся друзей должны
    подняться — перестраиваем такую ленту из БД."""
    rows = _author_posts(conn, friend_id)
    if not rows:
        return
    try:
        r = get_redis()
        key = _feed_key(user_id)
        card = r.zcard(key)
        r.zrem(key, *[r_['id'] for r_ in rows])
        if card >= FEED_LIMIT:
            rebuild_feed(conn, user_id)
    except redis.RedisError:
        logger.warning("remove_friend_posts: Redis недоступен, лента %s не очищена", user_id)


def rebuild_feed(conn, user_id: int) -> list:
    """Полная перестройка ленты из БД (ленивая при промахе / скрипт).
    Возвращает посты в API-формате, новые сверху."""
    cursor = conn.cursor()
    try:
        cursor.execute(FEED_SQL + " LIMIT %s", (user_id, FEED_LIMIT))
        rows = cursor.fetchall()
    finally:
        cursor.close()
    posts = [_row_to_post(r) for r in rows]
    try:
        pipe = get_redis().pipeline()
        key = _feed_key(user_id)
        pipe.delete(key)
        if rows:
            pipe.zadd(key, {r['id']: r['seq'] for r in rows})
            for post in posts:
                pipe.set(_post_key(post['id']), json.dumps(post, ensure_ascii=False))
        pipe.execute()
    except redis.RedisError:
        logger.warning("rebuild_feed: Redis недоступен, лента %s не перестроена", user_id)
    return posts


def sql_feed(conn, user_id: int, offset: int, limit: int) -> list:
    """Деградация при недоступном Redis: лента собирается SQL-запросом.
    Граница 1000 соблюдается так же, как в кэше."""
    if offset >= FEED_LIMIT:
        return []
    limit = min(limit, FEED_LIMIT - offset)
    cursor = conn.cursor()
    try:
        cursor.execute(FEED_SQL + " LIMIT %s OFFSET %s", (user_id, limit, offset))
        rows = cursor.fetchall()
    finally:
        cursor.close()
    return [_row_to_post(r) for r in rows]


def get_feed(conn, user_id: int, offset: int, limit: int) -> list:
    """Лента из кэша: страница читается одним Lua-вызовом (1 RTT).
    Промах ключа — ленивая перестройка; промах тела — добор из БД;
    RedisError — SQL-fallback."""
    try:
        r = get_redis()
        key = _feed_key(user_id)
        res = r.register_script(_READ_FEED_LUA)(keys=[key], args=[offset, limit])
        if res is None:
            posts = rebuild_feed(conn, user_id)
            return posts[offset:offset + limit]
        if not res:
            return []  # страница пуста (offset за пределами ленты)
        ids, raws = res
        result = []
        for post_id, raw in zip(ids, raws):
            if raw:
                result.append(json.loads(raw))
                continue
            # Промах тела поста: добираем из БД и дозаписываем в кэш.
            cursor = conn.cursor()
            try:
                cursor.execute(
                    "SELECT id::text, text, author_user_id FROM posts WHERE id = %s",
                    (post_id,)
                )
                row = cursor.fetchone()
            finally:
                cursor.close()
            if row:
                post = _row_to_post(row)
                cache_post(post)
                result.append(post)
            else:
                # Поста в БД нет (удалён при недоступном Redis) — чистый член.
                r.zrem(key, post_id)
        return result
    except redis.RedisError:
        logger.warning("get_feed: Redis недоступен, лента %s собрана из БД", user_id)
        return sql_feed(conn, user_id, offset, limit)