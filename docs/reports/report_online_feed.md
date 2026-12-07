# Отчёт по ДЗ «Онлайн-обновление ленты» (WebSocket + RabbitMQ)

Проект — учебная социальная сеть на FastAPI и PostgreSQL (без ORM). В этом ДЗ fan-out
ленты перестал быть синхронным: пост уходит в RabbitMQ, ленты друзей материализует
отдельный воркер, а уведомления о новых постах приходят только друзьям автора по
WebSocket `/post/feed/posted` (спецификация `asyncapi.json` Otus). Все адреса и команды
в отчёте — для локального запуска.

## 1. Как это работает

```text
POST /post/create
   └─ INSERT posts (PostgreSQL, источник правды)
   └─ publish → exchange "posts" (topic), rk "post.created", mandatory + confirms
                     │
             queue "feed.materialize"  (несколько воркеров-конкурентов)
                     │  перечитывает пост из БД; друзей ≤ 500 → fan-out сам
                     │  иначе → нарезка по 100 → queue "feed.fanout"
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

`POST /post/create` по-прежнему возвращает JSON-строку с id поста: REST-контракт не
менялся. После коммита в БД обработчик делает одну публикацию в очередь — ни Redis, ни
список друзей он не трогает.

Воркер перечитывает пост из PostgreSQL (`id, text, author_user_id, seq`) и принимает
решение по числу друзей: до 500 (`FEED_CELEBRITY_THRESHOLD`) материализует ленты сам,
больше — режет список на чанки по 100 (`FEED_CHUNK_SIZE`) и публикует задачи
`post.fanout`. Обработчик чанка ещё раз проверяет дружбу, пишет тело поста и делает ZADD
в существующие ключи лент (Lua-скрипт из прошлого ДЗ), после чего публикует по одному
WS-событию на друга.

Источник правды во всей цепочке — PostgreSQL, payload сообщения совещательный. Если пост
успели удалить, воркер это увидит и не воскресит его; если текст обновили — в кэш и в
событие уйдёт актуальный. Семантика кэша прежняя: warm-key-only (холодная лента целиком
перестроится из БД при чтении), лимит 1000 постов, `seq` как score.

Топология RabbitMQ:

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
- `post.fanout` — те же поля плюс `seq` и `friendIds` (чанк не больше 100 друзей);
- `ws.events` → канал `/post/feed/posted` — `{"postId", "postText", "author_user_id"}`.

Доставку получают только целевые пользователи: topic-обменник `ws.events` и routing key
`post.<user_id>`. На каждое соединение объявляется exclusive auto-delete очередь, поэтому
две вкладки получают событие независимо, а для отключённого клиента очередь просто
исчезает — уведомление не копится, лента догоняется через REST.

API публикует с `mandatory=True` и publisher confirms: если сообщение не подтверждено или
некуда маршрутизировать, обработчик откатывается на синхронный fan-out. Топологию
объявляют и API, и воркер, так что публикация не может уйти в обменник без очереди на
ещё не поднятом стенде.

Надёжность: очереди durable, сообщения persistent, подтверждения ручные. Ошибка
обработки — повтор через default exchange со счётчиком `x-retry`; после пяти повторов
сообщение уходит в `feed.dead`. Если недоступен сам брокер, воркер возвращает сообщение
в очередь (`requeue`), не расходуя retry-бюджет. WS-гейтвей биндит очередь до `accept()`,
поэтому между «клиент считает себя подписанным» и биндингом нет окна потери события.

## 2. «Эффект Леди Гаги»: chunked fan-out

Замер: селебрити с 30 000 друзей (дружба в обе стороны, ленты прогреты), пост через API,
время от публикации до появления поста во всех лентах.

| Воркеров | Время fan-out | Скорость |
| --- | --- | --- |
| 1 | 1.9 c | ~15 400 лент/с |
| 4 | 0.52 c | ~58 100 лент/с |
| 1 (100 000 друзей) | 5.78 c | ~17 300 лент/с |
| 4 (100 000 друзей) | 2.26 c | ~44 300 лент/с |

На 30 000 друзей ускорение ×3.7, на 100 000 — ×2.6: почти линейно. Публикация режется на
300 (для 30k) или 1000 (для 100k) чанков, и RabbitMQ раздаёт их всем воркерам, а не
одному. Сценарий — `scripts/lady_gaga_fanout.py`.

![Fan-out селебрити: 1 и 4 воркера](img/lady_gaga.png)

![Grafana: всплеск публикаций чанков](img/grafana_fanout_burst.jpeg)

![Grafana: рост consumers 1 → 4](img/grafana_consumers_scale.jpeg)

## 3. Масштабирование WebSocket-сервиса

Замер: 300 клиентов (JWT генерируется локально), дружба с publisher'ом, 3 поста — всего
900 событий. Соединения распределяются по явно заданным инстансам, принадлежность
проверяется по заголовку `X-WS-Instance` из handshake.

| Конфигурация | Соединения | Доставлено | Connect | P95 доставки |
| --- | --- | --- | --- | --- |
| 1 инстанс | 300 | 900/900 | 0.60–0.71 c | 66–109 мс |
| 3 инстанса | 300 (по 100) | 900/900 (по 300) | 0.35–0.41 c | 32–43 мс |

Соединения легли ровно по 100 на инстанс, каждый инстанс доставил свои 300 событий.
Время подключения и задержка доставки с тремя инстансами заметно ниже. Сценарий —
`scripts/ws_load.py`.

![Масштабирование WS: 1 и 3 инстанса](img/ws_scaling.png)

![Grafana: WS-соединения и события по инстансам](img/grafana_ws_events.jpeg)

## 4. Наблюдаемость

RabbitMQ отдаёт метрики встроенным плагином `rabbitmq_prometheus` в per-object режиме
(`monitoring/rabbitmq/rabbitmq.conf`); API, воркер и WS-сервис публикуют свои через
`prometheus-client`. Реплики `ws` и `worker` Prometheus находит через DNS service
discovery (`refresh_interval: 5s`), поэтому новые инстансы из `--scale` появляются в
targets без перезапуска.

| Источник | Метрики |
| --- | --- |
| RabbitMQ | глубина очередей `feed.*`, consumers, publish rate по очередям, глобальные delivered/ack, соединения и каналы |
| API | `feed_posts_created_total`, `feed_publish_fallback_total`, `feed_publish_seconds` |
| worker | `feed_posts_processed_total`, `feed_fanout_chunks_total`, `feed_materialize_seconds`, `feed_redis_errors_total`, `feed_retries_total`, `feed_dead_total`, `feed_ws_events_published_total` |
| ws | `ws_active_connections`, `ws_connections_total`, `ws_events_sent_total`, `ws_auth_failures_total` по инстансам |

Дашборд `online-feed` провижинится из `monitoring/grafana/dashboards/`. Скриншоты ниже
сняты во время живых прогонов с диапазоном «last 15 minutes».

![Grafana: дашборд Online feed](img/grafana_overview.jpeg)

![Grafana: метрики воркера](img/grafana_worker_metrics.jpeg)

## 5. Проверки

- `scripts/verify_ws.py` — 4/4 PASS: целевая доставка (B и C получают, посторонний D —
  нет), две вкладки одного пользователя, offline-клиент с догоном ленты через REST,
  невалидный токен. Отдельный режим `--expect-fallback` при остановленном брокере — 1/1
  PASS: пост создаётся, лента обновляется синхронно.
- `scripts/verify_feed.py` — 15/15 PASS. Кроме прежних сценариев кэша проверяются два
  случая «позднего события»: устаревший `post.created` после update не перезаписывает
  свежий текст, а после delete не воскрешает удалённый пост.
- Юнит-тесты `tests/test_feed_async.py` и `tests/test_ws_gateway.py` — 20/20 PASS:
  routing keys, нарезка чанков, API-формат тела в кэше (включая fallback), retry/DLQ,
  не-JSON poison-сообщение, декодирование и срок жизни JWT, awaited ack в WS.
- Poison-сообщение с битым JSON уходит в `feed.dead` после пяти повторов (юнит-тест и
  прогон на стенде).

## 6. Масштабирование RabbitMQ

Стенд работает на одном узле; в проде рост выглядит так.

1. **Кластер из трёх и более узлов** с общим Erlang cookie. Метаданные (обменники,
   биндинги, пользователи) реплицируются на все узлы, содержимое очередей — по политике
   репликации.
2. **Quorum-очереди вместо mirrored**: `x-queue-type=quorum`, фактор репликации 3, запись
   подтверждается большинством. Для ленты это важно: потеря `post.created` означала бы
   пропущенный fan-out.
3. **Балансировка подключений** через HAProxy или nginx stream с health-check
   `rabbitmq-diagnostics -q ping`. При отказе узла клиент переподключается на живой —
   у pika и aio-pika для этого уже есть цикл реконнекта.
4. **Партиционирование потока.** Topic-exchange адресует по ключу; при росте throughput
   добавляются шардированные очереди (`feed.materialize-0..K` с биндингами
   `post.created.<shard>`), и каждый воркер читает свою. Ключ шардинга — `author_user_id`,
   чтобы события одного автора шли по порядку.
5. **Мониторинг и autoscaling.** Prometheus и Grafana показывают глубину очередей
   (`rabbitmq_queue_messages_ready`), rate доставки, число consumers,
   `feed_retries_total` и `feed_dead_total`. `worker` масштабируется по глубине
   `feed.fanout`, WS — по `ws_active_connections`.
6. **Управление потоком.** Prefetch ограничивает число незавершённых доставок и честно
   делит чанки между воркерами; backpressure RabbitMQ (`blocked_connection_timeout`) даёт
   API сигнал уйти в fallback, а не копить задержку.

## 7. Ограничения

- Доставка at-least-once: повторное WS-событие возможно, клиент дедуплицирует по
  `postId`. Строгий порядок доставки не гарантируется; лента упорядочена по `seq`.
- Уведомление не копится для отключённого клиента: это real-time сигнал, а не почтовый
  ящик.
- Окно между перепроверкой дружбы и ZADD остаётся, но измеряется миллисекундами;
  полноценный outbox и версионирование — вне целей ДЗ.
- Повторы воркера идут без паузы, чтобы короткий сбой Redis не задерживал ленту. Если
  Redis недоступен несколько секунд, часть сообщений успевает уйти в `feed.dead`; они
  сохраняются в исходном виде и могут быть переиграны, в проде для этого нужен
  backoff и DLQ-парсер.
- Кэш Redis эфемерный, ленты перестраиваются лениво — как в прошлом ДЗ.
- Лабораторные упрощения: креды RabbitMQ `social/social`, Grafana `admin/admin`,
  `name: social` для стабильного внутреннего DNS реплик.

## 8. Воспроизведение

Запуск и все команды — в README, раздел «Онлайн-обновление ленты»:

```bash
docker compose --profile monitoring up -d --build
```

Замеры выполняются скриптами `scripts/lady_gaga_fanout.py` (1 и 4 воркера) и
`scripts/ws_load.py` (1 и 3 инстанса ws). Сырые JSON замеров лежат на стенде в
`scripts/data/` и в репозиторий не коммитятся.
