from fastapi import FastAPI, HTTPException, Depends, Query, Request, Response, status
from fastapi.security import OAuth2PasswordBearer, OAuth2PasswordRequestForm
from pydantic import BaseModel
from datetime import date
import logging
import time
from typing import Optional, Union
from uuid import uuid4, UUID
from jose import jwt, JWTError
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST
import psycopg2.errors
from database import get_db_connection, put_db_connection, _POOL_STATS
from auth import get_password_hash, verify_password, create_access_token, SECRET_KEY, ALGORITHM
from request_id import RequestIdMiddleware
import feed_cache
import mq
import chat_client
import counter_client


logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger(__name__)

app = FastAPI(title="Social Network Skeleton")
app.add_middleware(RequestIdMiddleware)
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="login")

# Метрики ДЗ «Онлайн-обновление ленты»: очередь и fallback публикаций.
FEED_POSTS_CREATED = Counter("feed_posts_created_total", "Создано постов (API)")
FEED_PUBLISH_FALLBACK = Counter(
    "feed_publish_fallback_total", "Публикаций в RabbitMQ с fallback на sync fan-out")
FEED_PUBLISH_SECONDS = Histogram(
    "feed_publish_seconds", "Время публикации события поста в RabbitMQ")

# Метрики фасада ДЗ «Масштабируемая подсистема диалогов»: прокси в чат-сервис.
DIALOG_PROXY_REQUESTS = Counter(
    "dialog_proxy_requests_total", "Запросы фасада старого API диалогов",
    ["op", "status"])
DIALOG_PROXY_SECONDS = Histogram(
    "dialog_proxy_seconds", "Время прокси-запросов фасада диалогов", ["op"])

# Best-effort счётчик постов: ошибка counter не ломает create/delete и не
# откатывает пост, но видна в метрике (расхождение чинит reconcile).
COUNTER_SYNC_FAILED = Counter(
    "counter_sync_failed_total",
    "Неудачные best-effort обновления счётчиков из API")

# Pydantic модели для валидации
class UserCreate(BaseModel):
    username: str
    password: str
    first_name: str
    last_name: str
    birth_date: date # Формат: YYYY-MM-DD, битая дата -> 422 на валидации
    gender: str
    interests: Optional[str] = None
    city: Optional[str] = None

class UserResponse(BaseModel):
    id: int
    first_name: str
    last_name: str
    birth_date: str
    gender: str
    interests: Optional[str] = None
    city: Optional[str] = None

# Зависимость для проверки токена
def get_current_user(token: str = Depends(oauth2_scheme)):
    credentials_exception = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Could not validate credentials",
        headers={"WWW-Authenticate": "Bearer"},
    )
    try:
        payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
        username: str = payload.get("sub")
        if username is None:
            raise credentials_exception
        return username
    except JWTError:
        raise credentials_exception

@app.post("/user/register", status_code=status.HTTP_201_CREATED)
def register_user(user: UserCreate):
    conn = get_db_connection()
    cursor = conn.cursor()

    hashed_password = get_password_hash(user.password)

    # Параметризованный запрос для защиты от SQL-инъекций
    query = """
        INSERT INTO users (username, password_hash, first_name, last_name, birth_date, gender, interests, city)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s) RETURNING id
    """
    try:
        # Рассчитываем на UNIQUE-ограничение БД: если username занят,
        # вставка атомарно упадёт с UniqueViolation даже при гонке запросов.
        cursor.execute(query, (
            user.username, hashed_password, user.first_name, user.last_name,
            user.birth_date, user.gender, user.interests, user.city
        ))
        user_id = cursor.fetchone()['id']
        conn.commit()
    except psycopg2.errors.UniqueViolation:
        conn.rollback()
        raise HTTPException(status_code=400, detail="Username already registered")
    finally:
        cursor.close()
        put_db_connection(conn)

    return {"id": user_id, "message": "User created successfully"}

class PerfWrite(BaseModel):
    payload: str


@app.post("/perf/write", status_code=status.HTTP_201_CREATED)
def perf_write(body: PerfWrite):
    """Тестовая запись на мастер (ДЗ №9 «Репликация», без auth).

    Пишет в write_test, который через streaming-репликацию доезжает до реплик.
    """
    conn = get_db_connection()
    cursor = conn.cursor()

    try:
        # Параметризованный запрос для защиты от SQL-инъекций
        cursor.execute(
            "INSERT INTO write_test (payload) VALUES (%s) RETURNING id",
            (body.payload,)
        )
        write_id = cursor.fetchone()['id']
        conn.commit()
    finally:
        cursor.close()
        put_db_connection(conn)

    return {"id": write_id}


@app.get("/debug/db-pool-stats")
def db_pool_stats():
    """Счётчики выданных соединений по пулам (master/replicas), без auth."""
    # Копия, чтобы наружу не уходила ссылка на живой счётчик.
    return dict(_POOL_STATS)


@app.get("/metrics")
def prometheus_metrics():
    """Метрики Prometheus (feed_posts_created_total и пр.), без auth."""
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/login")
def login(form_data: OAuth2PasswordRequestForm = Depends()):
    conn = get_db_connection()
    cursor = None
    # try/finally: при обрыве соединения курсор и соединение всё равно
    # возвращаются пулу, иначе пул исчерпывается после серии ошибок.
    try:
        cursor = conn.cursor()
        # Параметризованный запрос
        cursor.execute("SELECT id, password_hash FROM users WHERE username = %s", (form_data.username,))
        db_user = cursor.fetchone()
    finally:
        if cursor is not None:
            cursor.close()
        put_db_connection(conn)
    
    if not db_user or not verify_password(form_data.password, db_user['password_hash']):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Incorrect username or password",
            headers={"WWW-Authenticate": "Bearer"},
        )
    
    access_token = create_access_token(data={"sub": form_data.username, "uid": db_user['id']})
    return {"access_token": access_token, "token_type": "bearer"}

@app.get("/user/get/{user_id}", response_model=UserResponse)
def get_user(user_id: int, current_user: str = Depends(get_current_user)):
    conn = get_db_connection("replica")
    cursor = None
    try:
        cursor = conn.cursor()
        # Параметризованный запрос, не возвращаем пароль
        query = """
            SELECT id, first_name, last_name, birth_date::text, gender, interests, city
            FROM users WHERE id = %s
        """
        cursor.execute(query, (user_id,))
        user = cursor.fetchone()
    finally:
        if cursor is not None:
            cursor.close()
        put_db_connection(conn)
    
    if not user:
        raise HTTPException(status_code=404, detail="User not found")
    
    return user


@app.get("/user/search", response_model=list[UserResponse])
def search_users(
    first_name: str,
    last_name: str,
    limit: int = Query(20, ge=1, le=100),
    current_user: str = Depends(get_current_user),
):
    """Поиск анкет по префиксу имени И фамилии одновременно.

    Запрос вида: first_name LIKE 'Во%' AND last_name LIKE 'См%' ORDER BY id.
    Параметризация (%s) — подстановочные знаки (%) добавляются на стороне
    приложения, сам пользовательский ввод в SQL не попадает.
    """
    conn = get_db_connection("replica")
    cursor = None

    try:
        cursor = conn.cursor()
        query = """
            SELECT id, first_name, last_name, birth_date::text, gender, interests, city
            FROM users
            WHERE first_name LIKE %s AND last_name LIKE %s
            ORDER BY id
            LIMIT %s
        """
        cursor.execute(query, (first_name + "%", last_name + "%", limit))
        rows = cursor.fetchall()
    finally:
        if cursor is not None:
            cursor.close()
        put_db_connection(conn)

    return [
        UserResponse(
            id=r['id'], first_name=r['first_name'], last_name=r['last_name'],
            birth_date=r['birth_date'], gender=r['gender'],
            interests=r['interests'], city=r['city'],
        ) for r in rows
    ]

# ----------------------------------------------------------------------------
# ДЗ «Лента постов от друзей»: друзья и CRUD постов.
# Авторизация — существующий Bearer JWT; id пользователя берётся из claim uid
# (добавлен в /login), для старых токенов без uid — fallback username -> id.
# ----------------------------------------------------------------------------

def get_current_user_id(token: str = Depends(oauth2_scheme)) -> int:
    credentials_exception = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Could not validate credentials",
        headers={"WWW-Authenticate": "Bearer"},
    )
    try:
        payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
    except JWTError:
        raise credentials_exception
    uid = payload.get("uid")
    if uid is not None:
        return int(uid)
    username = payload.get("sub")
    if username is None:
        raise credentials_exception
    conn = get_db_connection()
    cursor = conn.cursor()
    try:
        cursor.execute("SELECT id FROM users WHERE username = %s", (username,))
        row = cursor.fetchone()
    finally:
        cursor.close()
        put_db_connection(conn)
    if not row:
        raise credentials_exception
    return row['id']


def _valid_post_id(post_id: str) -> str:
    """Битый UUID трактуем как отсутствующий пост (404), а не 500 от БД.
    Возвращает КАНОНИЧЕСКУЮ форму: PostgreSQL принимает uppercase/без
    дефисов как тот же uuid, но ключи Redis должны совпадать с лентой."""
    try:
        return str(UUID(post_id))
    except (ValueError, AttributeError, TypeError):
        raise HTTPException(status_code=404, detail="Post not found")


@app.put("/friend/add/{user_id}")
@app.put("/friend/set/{user_id}")
def add_friend(user_id: int, current_user_id: int = Depends(get_current_user_id)):
    """Дружба симметричная: две строки (A->B и B->A). /friend/set — алиас
    из актуальной спеки Otus, обработчик общий."""
    if user_id == current_user_id:
        raise HTTPException(status_code=400, detail="Нельзя добавить в друзья самого себя")
    conn = get_db_connection()
    cursor = conn.cursor()
    try:
        cursor.execute("SELECT id FROM users WHERE id = %s", (user_id,))
        if not cursor.fetchone():
            raise HTTPException(status_code=404, detail="User not found")
        cursor.execute(
            "INSERT INTO friends (user_id, friend_id) VALUES (%s, %s), (%s, %s) "
            "ON CONFLICT DO NOTHING",
            (current_user_id, user_id, user_id, current_user_id)
        )
        conn.commit()
        # Инвалидация: последние 1000 постов нового друга — в мою ленту,
        # мои — в ленту друга (только тёплые ключи, холодные перестроятся).
        feed_cache.backfill_friend_feed(conn, current_user_id, user_id)
        feed_cache.backfill_friend_feed(conn, user_id, current_user_id)
    finally:
        cursor.close()
        put_db_connection(conn)
    return {"message": "Пользователь успешно указал своего друга"}


@app.put("/friend/delete/{user_id}")
def delete_friend(user_id: int, current_user_id: int = Depends(get_current_user_id)):
    conn = get_db_connection()
    cursor = conn.cursor()
    try:
        cursor.execute(
            "DELETE FROM friends "
            "WHERE (user_id = %s AND friend_id = %s) OR (user_id = %s AND friend_id = %s)",
            (current_user_id, user_id, user_id, current_user_id)
        )
        conn.commit()
        # Инвалидация: посты бывшего друга убираем из обеих лент.
        feed_cache.remove_friend_posts(conn, current_user_id, user_id)
        feed_cache.remove_friend_posts(conn, user_id, current_user_id)
    finally:
        cursor.close()
        put_db_connection(conn)
    return {"message": "Пользователь успешно удалил из друзей пользователя"}


class PostCreate(BaseModel):
    text: str

class PostUpdate(BaseModel):
    id: str
    text: str

class Post(BaseModel):
    id: str
    text: str
    author_user_id: str


def publish_or_fanout(cursor, post: dict, seq: int) -> None:
    """Публикация события поста в очередь материализации.

    При недоступном брокере (или unroutable) — прежний синхронный fan-out:
    тело в кэш и ZADD в тёплые ленты друзей, чтобы пост не «застрял» только
    в БД. WS-событий в этом случае не будет, лента обновится при чтении.
    """
    with FEED_PUBLISH_SECONDS.time():
        ok = mq.publish_post_created(post["id"], post["text"], post["author_user_id"])
    if ok:
        return
    FEED_PUBLISH_FALLBACK.inc()
    # Тело в кэше — в API-формате (author_user_id строкой), как его пишет
    # и воркер: pydantic не приводит int -> str, иначе GET /post/get отдаёт 500.
    feed_cache.cache_post({"id": post["id"], "text": post["text"],
                           "author_user_id": str(post["author_user_id"])})
    cursor.execute("SELECT friend_id FROM friends WHERE user_id = %s", (post["author_user_id"],))
    friend_ids = [r['friend_id'] for r in cursor.fetchall()]
    feed_cache.fanout_post(post["id"], seq, friend_ids)


def _bump_posts_counter(user_id: int, delta: int, idempotency_key: str) -> bool:
    """Best-effort обновление posts:{user_id}; не бросает и не откатывает пост.

    Идемпотентный ключ post:{post_id}:create|delete защищает от двойного
    учёта при повторе. Источник истины — таблица posts: сбой counter только
    логируется и инкрементит counter_sync_failed_total, расхождение чинит
    scripts/reconcile_counters.py --namespace posts.
    """
    try:
        counter_client.apply(
            [{"namespace": "posts", "key": str(user_id), "delta": delta}],
            idempotency_key,
        )
    except Exception as exc:
        COUNTER_SYNC_FAILED.inc()
        logger.warning(
            "counter: не удалось обновить posts:%s (delta=%+d, key=%s): %s",
            user_id, delta, idempotency_key, exc)
        return False
    return True


@app.post("/post/create")
def create_post(body: PostCreate, current_user_id: int = Depends(get_current_user_id)):
    post_id = str(uuid4())
    conn = get_db_connection()
    cursor = conn.cursor()
    try:
        cursor.execute(
            "INSERT INTO posts (id, author_user_id, text) VALUES (%s, %s, %s) RETURNING seq",
            (post_id, current_user_id, body.text)
        )
        seq = cursor.fetchone()['seq']
        conn.commit()
        # Сначала коммит в БД, затем очередь: fan-out отложенный (воркер
        # перечитает пост из БД и сам разошлёт ленты и WS-события).
        FEED_POSTS_CREATED.inc()
        publish_or_fanout(
            cursor, {"id": post_id, "text": body.text, "author_user_id": current_user_id}, seq
        )
    finally:
        cursor.close()
        put_db_connection(conn)
    # Best-effort после коммита: пост уже создан, сбой counter не меняет ответ.
    _bump_posts_counter(current_user_id, 1, f"post:{post_id}:create")
    # По спеке Otus ответ — PostId, т.е. JSON-строка с идентификатором.
    return post_id


def _get_post_author(cursor, post_id: str) -> int:
    cursor.execute("SELECT author_user_id FROM posts WHERE id = %s", (post_id,))
    row = cursor.fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Post not found")
    return row['author_user_id']


@app.put("/post/update")
def update_post(body: PostUpdate, current_user_id: int = Depends(get_current_user_id)):
    body.id = _valid_post_id(body.id)
    conn = get_db_connection()
    cursor = conn.cursor()
    try:
        author = _get_post_author(cursor, body.id)
        if author != current_user_id:
            raise HTTPException(status_code=403, detail="Можно редактировать только свои посты")
        cursor.execute("UPDATE posts SET text = %s WHERE id = %s", (body.text, body.id))
        conn.commit()
        # Инвалидация тела: лента не трогается (id и score те же).
        feed_cache.cache_post({"id": body.id, "text": body.text, "author_user_id": str(author)})
    finally:
        cursor.close()
        put_db_connection(conn)
    return {"message": "Успешно изменен пост"}


@app.put("/post/delete/{post_id}")
def delete_post(post_id: str, current_user_id: int = Depends(get_current_user_id)):
    post_id = _valid_post_id(post_id)
    conn = get_db_connection()
    cursor = conn.cursor()
    try:
        author = _get_post_author(cursor, post_id)
        if author != current_user_id:
            raise HTTPException(status_code=403, detail="Можно удалять только свои посты")
        cursor.execute("DELETE FROM posts WHERE id = %s", (post_id,))
        conn.commit()
        # Инвалидация: тело + удаление поста из лент всех друзей автора.
        feed_cache.delete_cached_post(post_id)
        cursor.execute("SELECT friend_id FROM friends WHERE user_id = %s", (author,))
        friend_ids = [r['friend_id'] for r in cursor.fetchall()]
        feed_cache.remove_post_from_feeds(conn, post_id, friend_ids)
    finally:
        cursor.close()
        put_db_connection(conn)
    # Best-effort после коммита: удаление уже состоялось, counter — производное.
    _bump_posts_counter(author, -1, f"post:{post_id}:delete")
    return {"message": "Успешно удален пост"}


@app.get("/post/get/{post_id}", response_model=Post)
def get_post(post_id: str, current_user_id: int = Depends(get_current_user_id)):
    post_id = _valid_post_id(post_id)
    cached = feed_cache.get_cached_post(post_id)
    if cached:
        return Post(**cached)
    conn = get_db_connection()
    cursor = conn.cursor()
    try:
        cursor.execute(
            "SELECT id::text, text, author_user_id FROM posts WHERE id = %s",
            (post_id,)
        )
        row = cursor.fetchone()
    finally:
        cursor.close()
        put_db_connection(conn)
    if not row:
        raise HTTPException(status_code=404, detail="Post not found")
    post = {"id": row['id'], "text": row['text'], "author_user_id": str(row['author_user_id'])}
    feed_cache.cache_post(post)
    return Post(**post)


@app.get("/post/feed", response_model=list[Post])
def post_feed(
    offset: int = Query(0, ge=0),
    limit: int = Query(10, ge=1, le=1000),
    current_user_id: int = Depends(get_current_user_id),
):
    """Лента постов друзей (последние 1000) — из Redis-кэша.
    При промахе ключа лента лениво перестраивается из БД,
    при недоступном Redis — SQL-fallback."""
    conn = get_db_connection()
    try:
        return feed_cache.get_feed(conn, current_user_id, offset, limit)
    finally:
        put_db_connection(conn)


# ----------------------------------------------------------------------------
# ДЗ «Масштабируемая подсистема диалогов»: старый API /dialog/* — прокси-фасад
# в чат-сервис. JWT и X-Request-Id пробрасываются как есть; 404 получателя
# проверяется в монолите до прокси (приоритет над 503).
# ----------------------------------------------------------------------------

class DialogSend(BaseModel):
    text: str


@app.post("/dialog/{user_id}/send")
def dialog_send(
    user_id: int,
    body: DialogSend,
    request: Request,
    current_user_id: int = Depends(get_current_user_id),
):
    """Отправка сообщения пользователю user_id в диалог пары (текущий, user_id)."""
    conn = get_db_connection()
    cursor = conn.cursor()
    try:
        # FK из распределённой messages в локальную users Citus не поддерживает —
        # существование получателя проверяем здесь, до прокси (404 важнее 503).
        cursor.execute("SELECT id FROM users WHERE id = %s", (user_id,))
        if not cursor.fetchone():
            raise HTTPException(status_code=404, detail="User not found")
    finally:
        cursor.close()
        put_db_connection(conn)
    # Старый контракт важнее порядка прокси: self-send — 400 ещё до чата,
    # даже если хранилище недоступно (иначе клиент получил бы 503).
    if user_id == current_user_id:
        DIALOG_PROXY_REQUESTS.labels(op="send", status="self").inc()
        raise HTTPException(
            status_code=400, detail="Нельзя отправить сообщение самому себе")
    auth_header = request.headers.get("authorization", "")
    started = time.perf_counter()
    try:
        proxy_status, payload = chat_client.proxy_send(
            user_id, body.text, auth_header)
    except chat_client.ChatUnavailable:
        DIALOG_PROXY_REQUESTS.labels(op="send", status="unavailable").inc()
        raise HTTPException(status_code=503, detail="Dialog storage unavailable")
    finally:
        DIALOG_PROXY_SECONDS.labels(op="send").observe(
            time.perf_counter() - started)
    if proxy_status == 201:
        DIALOG_PROXY_REQUESTS.labels(op="send", status="ok").inc()
        return {"message": "Сообщение отправлено"}
    if proxy_status == 400:
        DIALOG_PROXY_REQUESTS.labels(op="send", status="self").inc()
        raise HTTPException(
            status_code=400,
            detail=payload.get("detail", "Нельзя отправить сообщение самому себе"))
    if proxy_status == 404:
        DIALOG_PROXY_REQUESTS.labels(op="send", status="not_found").inc()
        raise HTTPException(status_code=404, detail="User not found")
    DIALOG_PROXY_REQUESTS.labels(op="send", status="error").inc()
    raise HTTPException(status_code=500, detail="Dialog storage error")


@app.get("/dialog/{user_id}/list")
def dialog_list(
    user_id: int,
    request: Request,
    current_user_id: int = Depends(get_current_user_id),
):
    """Диалог между текущим пользователем и user_id, хронологически (старые сверху)."""
    conn = get_db_connection()
    cursor = conn.cursor()
    try:
        cursor.execute("SELECT id FROM users WHERE id = %s", (user_id,))
        if not cursor.fetchone():
            raise HTTPException(status_code=404, detail="User not found")
    finally:
        cursor.close()
        put_db_connection(conn)
    auth_header = request.headers.get("authorization", "")
    started = time.perf_counter()
    try:
        messages = chat_client.proxy_list(current_user_id, user_id, auth_header)
    except chat_client.ChatUnavailable:
        DIALOG_PROXY_REQUESTS.labels(op="list", status="unavailable").inc()
        raise HTTPException(status_code=503, detail="Dialog storage unavailable")
    finally:
        DIALOG_PROXY_SECONDS.labels(op="list").observe(
            time.perf_counter() - started)
    DIALOG_PROXY_REQUESTS.labels(op="list", status="ok").inc()
    # v1 отдаёт newest-first с id/created_at; старый API — хронологически
    # и только from/to/text.
    return [{"from": m["from"], "to": m["to"], "text": m["text"]}
            for m in reversed(messages)]


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)