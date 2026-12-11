import psycopg2
import psycopg2.extras
import itertools
import logging
import threading
import time
from psycopg2.pool import ThreadedConnectionPool, PoolError
import os

DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "social_network")
DB_USER = os.getenv("DB_USER", "postgres") # В проде поменять на нормального пользователя.
DB_PASSWORD = os.getenv("DB_PASSWORD", "postgres") # В проде поменять на нормального пользователя.

# Пул соединений: суммарный размер по всем воркерам uvicorn должен оставаться
# заметно ниже max_connections в PostgreSQL (по умолчанию 100), иначе под
# пиковым параллелизмом БД начнёт отдавать "too many clients".
DB_POOL_MIN = int(os.getenv("DB_POOL_MIN", "1"))
DB_POOL_MAX = int(os.getenv("DB_POOL_MAX", "20"))

# ДЗ №9 «Репликация»: REPLICA_URLS — запятая-разделённый список host:port
# читающих реплик, роутинг запросов идёт на уровне бекенда:
# запись -> мастер, чтение -> round-robin по репликам.
def _parse_replica_urls(raw: str) -> tuple:
    """'host:port,host:port' -> ((host, port), ...). Пустой/битый список -> ()."""
    urls = []
    for part in (raw or "").split(","):
        part = part.strip()
        if not part:
            continue
        host, _, port = part.rpartition(":")
        if not host or not port.isdigit():
            continue
        urls.append((host, int(port)))
    return tuple(urls)


REPLICA_URLS = _parse_replica_urls(os.getenv("REPLICA_URLS", "localhost:5433,localhost:5434"))

logger = logging.getLogger(__name__)

_pool: ThreadedConnectionPool | None = None
_pool_init_lock = threading.Lock() # защищает ленивую инициализацию мастер-пула
# Пулы реплик: по одному ThreadedConnectionPool на реплику (у пула psycopg2
# единые kwargs, поэтому несколько хостов = несколько пулов). Ленивая
# инициализация — создаём при первом чтении, а не при импорте модуля.
_replica_pools: list[ThreadedConnectionPool] = []
_replicas_initialized = False
_replica_rr = None # itertools.cycle по индексам _replica_pools
_replica_init_lock = threading.Lock() # защищает ленивую инициализацию пулов реплик

# Счётчики ВЫДАННЫХ соединений по пулам (отдаются в GET /debug/db-pool-stats).
_POOL_STATS = {"master": 0, "replicas": 0}


class TaggedConnection(psycopg2.extensions.connection):
    """Подкласс psycopg2-соединения: у базового C-extension объекта нет
    __dict__, поэтому служебные атрибуты (_pool_role, _owner_pool) можно
    вешать только на экземпляры подкласса (connection_factory)."""
    pass


def _get_pool() -> ThreadedConnectionPool:
    global _pool
    # Быстрый путь без замка: после первой инициализации _pool только читается.
    if _pool is None:
        # Double-checked locking: на холодном старте два потока могли
        # одновременно увидеть _pool is None и создать два пула. Глобальным
        # оставался один, а соединения из второго возвращались через
        # put_db_connection в чужой пул -> PoolError "trying to put unkeyed
        # connection". Вторая проверка под замком гарантирует один пул.
        with _pool_init_lock:
            if _pool is None:
                _pool = ThreadedConnectionPool(
                    DB_POOL_MIN, DB_POOL_MAX,
                    host=DB_HOST, port=DB_PORT, dbname=DB_NAME,
                    user=DB_USER, password=DB_PASSWORD,
                    cursor_factory=psycopg2.extras.RealDictCursor,
                    connection_factory=TaggedConnection
                )
    return _pool


def _get_replica_pools() -> list:
    """Лениво создать пулы реплик (тот же стиль настроек, что у мастера).

    Недоступная реплика просто не попадает в роутинг — чтение уедет на мастера.
    """
    global _replicas_initialized, _replica_rr
    # Проверка-затем-инициализация целиком под замком: иначе конкурентный
    # первый читатель мог бы увидеть частично заполненный _replica_pools
    # с _replica_rr = None (next(None) -> 500). Флаг ставится ПОСЛЕ
    # построения пулов: пока он не поднят, другие потоки либо ждут на
    # замке, либо сами выполняют инициализацию.
    with _replica_init_lock:
        if not _replicas_initialized:
            for host, port in REPLICA_URLS:
                try:
                    _replica_pools.append(ThreadedConnectionPool(
                        DB_POOL_MIN, DB_POOL_MAX,
                        host=host, port=port, dbname=DB_NAME,
                        user=DB_USER, password=DB_PASSWORD,
                        cursor_factory=psycopg2.extras.RealDictCursor,
                        connection_factory=TaggedConnection
                    ))
                except psycopg2.Error:
                    pass # реплика недоступна — роутим мимо неё
            if _replica_pools:
                _replica_rr = itertools.cycle(range(len(_replica_pools)))
            _replicas_initialized = True
    return _replica_pools


def get_db_connection(role: str = "master", timeout: float = 30.0):
    """Выдать соединение из пула, при исчерпании пула — дождаться освобождения.

    Выданное соединение проверяется запросом SELECT 1: битое (узел БД упал)
    выбрасывается из пула, и в пределах timeout запрашивается следующее.

    role="replica" — round-robin по репликам; если реплик нет/недоступны —
    fallback на мастер-пул (обратная совместимость: старые вызовы без роли
    продолжают получать мастер).
    """
    # Опечатка в роли ("replicas") не должна молча уходить в мастер.
    if role not in ("master", "replica"):
        raise ValueError(
            f"get_db_connection: неизвестная роль {role!r} — "
            "ожидается 'master' или 'replica'"
        )
    use_replica = False
    pools: list = []
    if role == "replica":
        pools = _get_replica_pools()
        use_replica = bool(pools)

    deadline = time.monotonic() + timeout
    while True:
        conn = None
        try:
            if use_replica:
                pool = pools[next(_replica_rr)]
                conn = pool.getconn()
            else:
                pool = _get_pool()
                conn = pool.getconn()
            # ДЗ «Отказоустойчивость»: после kill -9 узла psycopg2-пул может
            # хранить уже мёртвое соединение и бесконечно выдавать его снова.
            # SELECT 1 выявляет обрыв здесь, а не в обработчике запроса.
            cur = conn.cursor()
            try:
                cur.execute("SELECT 1")
            finally:
                cur.close()
            # Помечаем соединение, чтобы put_db_connection вернул его в свой пул.
            conn._pool_role = "replica" if use_replica else "master"
            conn._owner_pool = pool
            _POOL_STATS["replicas" if use_replica else "master"] += 1
            return conn
        except (psycopg2.OperationalError, psycopg2.InterfaceError):
            # Битое соединение выбрасываем из пула, чтобы не выдать его снова.
            if conn is not None:
                pool.putconn(conn, close=True)
                logger.warning("битое соединение %s выброшено", role)
            if time.monotonic() > deadline:
                raise
            time.sleep(0.02)
        except PoolError:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.02)


def put_db_connection(conn):
    """Вернуть соединение в пул-владелец. ВСЕГДА вызывать вместо conn.close().

    Закрытое соединение (closed == 1) в пул не возвращается, а выбрасывается:
    иначе пул снова выдаст его как живое.
    """
    # _owner_pool проставляется в get_db_connection для любой роли, поэтому
    # возвращаем в него напрямую. Возврат master-соединения не в свой пул
    # (например, во второй пул, созданный при гонке инициализации) давал
    # PoolError "trying to put unkeyed connection".
    owner = getattr(conn, "_owner_pool", None)
    # Закрытое соединение (обрыв во время запроса) в пул не возвращаем:
    # иначе пул снова выдаст его как живое.
    closed = getattr(conn, "closed", 0) == 1
    if owner is not None:
        if closed:
            owner.putconn(conn, close=True)
        else:
            owner.putconn(conn)
    else:
        # Старые/непомеченные соединения: владелец неизвестен, отдаём в мастер.
        master = _get_pool()
        if closed:
            master.putconn(conn, close=True)
        else:
            master.putconn(conn)
