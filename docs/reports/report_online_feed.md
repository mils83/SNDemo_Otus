# Отчёт по ДЗ «Онлайн-обновление ленты» (WebSocket + RabbitMQ)

Это продолжение скелета социальной сети на FastAPI и PostgreSQL (без ORM).
Fan-out ленты перестал быть синхронным: пост уходит в RabbitMQ, ленты друзей
материализует отдельный воркер, а событие о новом посте доставляется только
друзьям автора по WebSocket `/post/feed/posted` (спецификация `asyncapi.json`
Otus). Отчёт и все адреса — для полностью локального запуска.

## 1. Архитектура

Весь стек поднимается одной командой:

```bash
docker compose --profile monitoring up -d --build
```

| Сервис | Образ | Порт | Назначение |
| --- | --- | --- | --- |
| db | postgres:18 | 5432 | источник правды: анкеты, друзья, посты |
| redis | redis:7-alpine | 6379 | ленты и тела постов (как в прошлом ДЗ) |
| app | python:3.12-slim (Dockerfile) | 8000 | REST API (`POST /post/create` → публикация в очередь) |
| rabbitmq | rabbitmq:3-management | 5672/15672/15692 | брокер, management UI, метрики |
| worker | тот же образ, `python feed_worker.py` | — | отложенная материализация + fan-out |
| ws | тот же образ, `uvicorn ws_gateway:app` | 8001–8003 | WebSocket-гейтвей |
| prometheus / grafana | профиль `monitoring` | 9090/3000 | метрики и дашборд «Online feed» |

Поток события:

```
POST /post/create
   └─ INSERT posts (PostgreSQL, источник правды)
   └─ publish → exchange "posts" (topic), rk "post.created", mandatory + confirms
                     │
             queue "feed.materialize"  (competing consumers: worker × N)
                     │  перечитывает пост из БД; друзей ≤ 500 → fan-out сам
                     │  иначе → нарезка по 100 → queue "feed.fanout" (worker × N)
                     ▼
        Redis: post:{id} SET (тело в API-формате),
               feed:{friend} ZADD (только «тёплые» ключи, обрезка до 1000)
                     │
                     └─ publish → exchange "ws.events" (topic), rk "post.<friend_id>"
                                       │
                       exclusive auto-delete очередь на каждое WS-соединение
                                       │
                                  ws-сервис → клиент {postId, postText, author_user_id}
```

Ключевые свойства:

- **REST-контракт не изменился**: `POST /post/create` возвращает JSON-строку с id поста.
- **Источник правды — PostgreSQL.** Воркер перечитывает пост при обработке:
  удалённый пост не воскрешается, текст берётся актуальный, payload сообщения —
  совещательный. Чанк-обработчик дополнительно перепроверяет дружбу
  (`WHERE user_id = ANY(chunk) AND friend_id = автор`) — бывший друг не получит
  ни ZADD в ленту, ни WS-событие.
- **Только целевые получатели.** Topic-обменник `ws.events`, routing key
  `post.<user_id>`, очередь на каждое соединение. Две вкладки — две очереди,
  обе получают событие; отключился — очереди нет, publish молча отбрасывается
  (offline-клиент догоняет ленту через REST).
- **Линейная масштабируемость.** Инстансы `ws` не имеют общего состояния
  (каждое соединение — своя очередь), масштабируются `--scale ws=N`.
- **Надёжность.** Очереди durable, сообщения persistent, ручной ack.
  Ошибка обработки → повтор через default exchange со счётчиком `x-retry`,
  после 5 повторов → DLQ `feed.dead`. Ошибка брокера при публикации →
  `basic_nack(requeue=True)` (retry-бюджет не тратится). Недоступный брокер при
  создании поста → синхронный fallback fan-out (пост не теряется).
- WS-гейтвей биндит очередь **до** `accept()`: между «клиент считает себя
  подписанным» и биндингом нет окна, в которое событие ушло бы в exchange без очереди.

Sequence (создание поста):

```
Клиент        API              RabbitMQ              Worker            Redis       ws-сервис      Подписчик
  │ POST /post/create │              │                  │               │             │             │
  │──────────────────>│ INSERT+commit│                  │               │             │             │
  │                   │─ post.created│                  │               │             │             │
  │<───── postId ─────│              │─ deliver ───────>│               │             │             │
  │                   │              │                  │─ SELECT поста │             │             │
  │                   │              │                  │─ ZADD лент ──>│             │             │
  │                   │              │<─ post.<uid> ────│               │             │             │
  │                   │              │─ deliver ───────────────────────────────────────>│             │
  │                   │              │                  │               │             │─ send_text ─>│
```

## 2. Топология RabbitMQ

| Объект | Тип | Ключ/биндинг | Назначение |
| --- | --- | --- | --- |
| exchange `posts` | topic, durable | — | события публикации постов |
| queue `feed.materialize` | durable | `post.created` | отложенная материализация лент |
| queue `feed.fanout` | durable | `post.fanout` | чанки fan-out селебрити |
| queue `feed.dead` | durable | — | DLQ сообщений, исчерпавших повторы |
| exchange `ws.events` | topic, durable | — | per-user WS-события |
| queue `amq.gen-…` | exclusive, auto-delete | `post.<uid>` | по одной на WS-соединение |

Форматы сообщений:

- `post.created` — `{"postId", "postText", "author_user_id"}` (payload asyncapi);
- `post.fanout` — то же + `{"seq", "friendIds": [...]}` (чанк ≤ 100 друзей);
- `ws.events` → канал `/post/feed/posted` — `{"postId", "postText", "author_user_id"}`.

API публикует с `mandatory=True` и publisher confirms: unroutable/неподтверждённое
сообщение — сигнал откатиться на sync fan-out, а не тихая потеря. Топологию
объявляют и API, и воркер (идемпотентно) — публикация не может уйти в exchange
без очереди на ещё не поднятом стенде.

## 3. Отложенная материализация

Обработчик `POST /post/create` больше не пишет ни в Redis, ни в списки друзей:
после коммита в БД — одна публикация в очередь. Воркер:

1. перечитывает пост из PostgreSQL (`id, text, author_user_id, seq`);
2. считает друзей автора: ≤ 500 (`FEED_CELEBRITY_THRESHOLD`) — материализует сам,
   иначе режет на чанки (`FEED_CHUNK_SIZE=100`) и публикует задачи `post.fanout`;
3. обработчик чанка перепроверяет дружбу, пишет тело поста (API-формат,
   `author_user_id` строкой) и делает ZADD в **существующие** ключи лент
   (Lua-скрипт прошлых ДЗ), затем публикует по одному WS-событию на друга.

Semantics сохранены из прошлого ДЗ: warm-key-only (холодная лента целиком
перестроится из БД при чтении, частичная запись в холодный ключ невозможна),
лимит 1000, `seq` как score. Повторная доставка (at-least-once) безопасна:
ZADD идемпотентен, клиент дедуплицирует по `postId`. Порядок между воркерами
не гарантирован, но лента сортируется по `seq`.

## 4. «Эффект Леди Гаги»: chunked fan-out

Замер: селебрити с 30 000 друзей (дружба в обе стороны, ленты прогреты), пост
через API, время от публикации до появления поста во **всех** лентах.

| Воркеров | Время fan-out | Скорость |
| --- | --- | --- |
| 1 | 1.9 c | ~15 400 лент/с |
| 4 | 0.52 c | ~58 100 лент/с |
| 1 (100 000 друзей) | 5.78 c | ~17 300 лент/с |
| 4 (100 000 друзей) | 2.26 c | ~44 300 лент/с |

Ускорение ×3.7 на 4 воркерах — почти линейное: нарезка на 300 чанков позволяет
RabbitMQ раздавать задачи competing consumers'ам без «одного бедного воркера».
Сценарий: `scripts/lady_gaga_fanout.py`; график — `docs/reports/img/lady_gaga.png`.

![Grafana: всплеск публикаций чанков](img/grafana_fanout_burst.jpeg)

![Grafana: рост consumers 1 → 4](img/grafana_consumers_scale.jpeg)

## 5. Масштабируемость WebSocket-сервиса

Замер: 300 клиентов (JWT генерируется локально), дружба с publisher'ом,
3 поста = 900 событий; соединения распределены по явно заданным инстансам,
вклад каждого проверяется по заголовку `X-WS-Instance` из handshake.

| Конфигурация | Соединения | delivered | Connect | P95 доставки |
| --- | --- | --- | --- | --- |
| 1 инстанс | 300 | 900/900 | 0.60–0.71 c | 66–109 мс |
| 3 инстанса | 300 (по 100) | 900/900 (по 300) | 0.35–0.41 c | 32–43 мс |

Соединения распределились ровно по 100 на инстанс, каждый инстанс доставил
свои 300 событий — рост числа инстансов даёт близкое к линейному улучшение
времени подключения и задержек. Сценарий: `scripts/ws_load.py`;
график — `docs/reports/img/ws_scaling.png`.

![Grafana: WS-соединения и события по инстансам](img/grafana_ws_events.jpeg)

![Grafana: дашборд целиком](img/grafana_overview.jpeg)

![Grafana: метрики воркера](img/grafana_worker_metrics.jpeg)

## 6. Наблюдаемость (Prometheus + Grafana)

Дашборд `online-feed` (провижининг `monitoring/grafana/dashboards/`), панели:

| Источник | Что видно |
| --- | --- |
| RabbitMQ (`rabbitmq_prometheus`, per-object) | глубина очередей `feed.*`, consumers, publish rate по очередям, глобальные delivered/ack, соединения и каналы |
| API (`/metrics`) | `feed_posts_created_total`, `feed_publish_fallback_total`, `feed_publish_seconds` |
| worker (`:9101`) | `feed_posts_processed_total`, `feed_fanout_chunks_total`, гистограмма `feed_materialize_seconds`, `feed_redis_errors_total`, `feed_retries_total`, `feed_dead_total`, `feed_ws_events_published_total` |
| ws (`/metrics`) | `ws_active_connections`, `ws_connections_total`, `ws_events_sent_total`, `ws_auth_failures_total` по инстансам |

Реплики `ws`/`worker` собираются через Prometheus DNS service discovery
(`refresh_interval: 5s`) — новые инстансы из `--scale` появляются в targets
без перезапуска. Скриншоты выше сняты во время живых прогонов на дашборде
с диапазоном «last 15 minutes».

Проверка сценариев:

- `scripts/verify_ws.py` — 4/4 PASS: целевая доставка (B/C получают, D нет),
  две вкладки, offline-клиент, невалидный токен; при остановленном брокере
  `--expect-fallback` — 1/1 PASS.
- `scripts/verify_feed.py` — 15/15 PASS, включая два новых сценария «позднего
  события»: имитируем доставку устаревшего `post.created` после update/delete —
  воркер берёт состояние из БД, свежий текст не перезаписывается, удалённый
  пост не воскресает.
- Poison-сообщение уходит в `feed.dead` за 5 повторов (проверено «битым»
  сообщением на стенде).

## 7. Масштабирование RabbitMQ (описание процесса)

Стенд использует один узел; в проде рост решается так:

1. **Кластер из 3+ узлов.** `rabbitmq` с общим Erlang cookie, узлы в одной
   сети. Metadata (exchanges, bindings, users) реплицируется на все узлы всегда;
   содержимое очередей — по политике репликации.
2. **Quorum-очереди вместо mirrored** (classic mirrored queues deprecated):
   `x-queue-type=quorum`, фактор репликации 3, запись подтверждается
   большинством. Для очередей ленты это критично: потеря `post.created`
   означала бы пропущенный fan-out.
3. **Балансировка подключений.** Клиенты (API, воркеры, ws-инстансы) идут через
   TCP-балансировщик (HAProxy/nginx stream) с health-check `rabbitmq-diagnostics
   -q ping`; отказ узла — переподключение на живой (у pika/aio-pika это уже
   реализовано как реконнект-цикл).
4. **Партиционирование потока.** Topic-exchange сам даёт адресацию по ключу;
   при росте черезput'а — несколько шардированных exchange'ов/очередей
   (`feed.materialize-0..K` с биндингами `post.created.<shard>`), воркеры
   читают свои очереди. Ключ шардинга — `author_user_id`, чтобы события одного
   автора шли по порядку.
5. **Мониторинг и autoscaling.** Prometheus + Grafana: глубина очередей
   (`rabbitmq_queue_messages_ready`), rate доставки, число consumers,
   `feed_retries_total`/`feed_dead_total`. HPA/скрипт масштабирует `worker`
   по глубине `feed.fanout`; для WS — по `ws_active_connections`.
6. **Управление потоком.** Prefetch воркеров ограничивает незавершённые
   доставки (честное распределение чанков); RabbitMQ backpressure
   (`blocked_connection_timeout`) даёт API сигнал уйти в fallback, а не копить
   latency.

## 8. Ограничения

- Доставка **at-least-once**: повторное WS-событие возможно, клиент
  дедуплицирует по `postId`. Строгий порядок доставки не гарантируется;
  лента всегда упорядочена по `seq`.
- Событие WS «не копится» для отсутствующих подписчиков (by design): это
  уведомление в реальном времени, а не почтовый ящик.
- Окно гонки «перепроверка дружбы → ZADD» остаётся, но мало (миллисекунды);
  полноценный outbox/версионирование — вне целей ДЗ.
- Повторы воркера идут без паузы (быстрый цикл retry, чтобы короткий сбой
  Redis не задерживал ленту): многосекундный сбой Redis может отправить часть
  сообщений в `feed.dead` до возврата Redis. В проде это лечится backoff/DLQ-парсером
  (сообщения в DLQ — исходные, их можно переиграть). Сбой брокера retry-бюджет
  не расходует: такие сообщения просто requeue.
- Кэш Redis эфемерный, ленты перестраиваются лениво — как в прошлом ДЗ.
- Лабораторные упрощения: креды RabbitMQ `social/social`, Grafana `admin/admin`,
  `name: social` для стабильного внутреннего DNS реплик.

## 9. Воспроизведение

Все команды — в README (раздел «Онлайн-обновление ленты»), запуск локальный:
`docker compose --profile monitoring up -d --build`. Отдельные замеры —
`lady_gaga_fanout.py` (1 vs 4 воркера) и `ws_load.py` (1 vs 3 инстанса ws);
сырые JSON замеров лежат на стенде в `scripts/data/`.
