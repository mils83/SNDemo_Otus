# Дизайн: ДЗ «Сервис счётчиков»

## 1. Намерение и зачем

Выполнить домашнее задание «Сервис счётчиков»: сделать высоконагруженный сервис,
который хранит и отдаёт целочисленные счётчики, обеспечивает консистентность
счётчика и реального состояния через SAGA, и показать его на реальных сценариях
проекта.

Сервис должен быть доменно-нейтральным: он не знает, что такое диалог, сообщение
или пост. Счётчик — это пара `(namespace, key)` и целое значение. Доменные
смыслы и имена ключей задают производители:

- чат: `unread:{user_id}:{dialog_id}` — непрочитанные в диалоге;
- чат: `unread:{user_id}:total` — суммарно непрочитанные;
- монолит: `posts:{user_id}` — число постов автора.

Это позволяет позже добавить `photos:{user_id}`, `feed:{user_id}` и любой другой
счётчик без изменения сервиса.

## 2. Цели / не-цели / анти-цели

**Цели**

1. Отдельный сервис `counter` (FastAPI, отдельный контейнер) с generic API:
   инкремент/декремент, batch-применение, установка значения, чтение одного и
   пачки счётчиков, листинг по namespace/prefix.
2. Высокая нагрузка на чтение: Redis как кэш, PostgreSQL как durable-истина,
   горизонтальное масштабирование stateless-реплик за Nginx.
3. Консистентность через оркестрированную SAGA: производитель ведёт шаги,
   counter — идемпотентный участник; transactional outbox у чата, повторные
   попытки, компенсации и reconciliation-сверка.
4. Два независимых производителя: непрочитанные чата (основной SAGA-сценарий)
   и счётчик постов автора (доказательство переиспользования).
5. Пользовательское отображение счётчиков: read-only эндпоинты чата
   (`/v1/dialogs/{id}/unread`, `/v1/users/me/unread`) и demo-скрипт для
   generic-счётчиков.
6. Отдельные `counter-db` и `counter-redis`: изоляция отказов и отсутствие
   общей схемы/ключей с социальной сетью.
7. Проверки: unit-тесты, TAP-тесты Tarantool, сквозной `verify_counters.py`,
   нагрузочный сценарий и chaos-сценарии; отчёт с архитектурой и замерами.

**Не-цели**

- Загрузка фотографий и новый домен профиля: счётчик постов — достаточный
  второй производитель.
- Exactly-once доставка: гарантия at-least-once + идемпотентность.
- Распределённые транзакции/2PC между чатом/Tarantool и counter-db.
- Kafka, Redis Cluster, vshard, отдельный API-gateway для counter.
- Полноценный frontend: отображение — API, Swagger и demo-скрипт.
- Переписывание postgres-baseline чата: SAGA-путь работает на Tarantool-бэкенде
  (основной режим), baseline остаётся режимом сравнения прошлого ДЗ.

**Анти-цели (провал)**

- Counter-сервис импортирует код чата, ходит в его Tarantool/Redis или знает
  формат `dialog_id`.
- Счётчик непрочитанных считается сканированием сообщений на каждом чтении.
- Повторная команда удваивает значение; потерянная команда не чинится.
- Counter-сервис и чат делят базу или кэш (противоречит решению об изоляции).
- Старые API и тесты прошлых ДЗ ломаются.
- В отчёте заявлена strong consistency вместо честной eventual consistency.
- В репозиторий попадают адреса/пути рабочего стенда.

## 3. Ограничения

- Практические прогоны — на DockerHost по SSH (`.superpowers/remote-env.md`,
  не коммитится); README/отчёт/скрипты — только `localhost`.
- Ветка `hw-counter-service` от `hw-fault-tolerance`; коммиты на русском.
- Стиль проекта: синхронный Python, `psycopg2`, русские комментарии,
  параметризованные SQL, FastAPI + prometheus-client.
- Стенд — единый compose; новые сервисы добавляются в него, старые не ломаются.
- Лабораторные креды (`counter/counter`, service-token) — осознанное упрощение;
  в проде нужны секреты и mTLS/network policy.
- Перед коммитом — проверка staged-файлов по `.superpowers/hygiene-pattern.txt`.

## 4. Рассмотренные подходы

### 4.1. Как обновляются счётчики

1. **Оркестрированная SAGA по REST (выбран).** Производитель вызывает
   идемпотентные команды counter-сервиса; шаги саги и компенсации живут в
   производителе, counter — пассивный участник. Прозрачно, тестируемо,
   counter не знает доменных событий.
2. **Хореография через RabbitMQ.** Производители публикуют события, counter
   подписан на них. Слабее связан по времени, но counter начинает зависеть от
   чужих event-схем, сложнее трассировка и демонстрация SAGA.
3. **Гибрид (REST на чтение/сброс, MQ на инкременты).** Две модели доставки,
   больше кода и точек отказа без выигрыша для ДЗ.

Выбран вариант 1. Отказ от синхронного вызова в критическом пути пользователя
решается transactional outbox у чата: сообщение и событие для счётчика
фиксируются одной локальной транзакцией Tarantool, а relay доставляет команду
асинхронно.

### 4.2. Хранение

1. **PostgreSQL (durable) + Redis (кэш) (выбран).** Классическая схема для
   read-heavy сервиса: истина переживает рестарты, горячие чтения идут из
   памяти. Redis можно потерять без потери данных.
2. **Tarantool (memtx + WAL).** Быстро, но смешивает counter с хранилищем чата
   и усложняет изоляцию; для generic-сервиса меньше подходит.
3. **Только Redis.** Максимально быстро, но без persistence/репликации в стенде
   счётчики теряются; для «консистентности» неприемлемо.

Выбран вариант 1.

### 4.3. Изоляция

1. **Отдельные `counter-db` и `counter-redis` (выбран, решение пользователя).**
   Падение социальной БД/кэша не роняет счётчики, и наоборот; свои лимиты,
   бэкапы, eviction и масштабирование; нет общих ключей и схемы.
2. Общие Postgres/Redis с отдельной БД/индексом — дешевле по контейнерам, но
   общая судьба и неявная связность; противоречит требованию низкой связности.

Выбран вариант 1. Обоснование фиксируется в отчёте отдельным разделом.

### 4.4. Отображение

1. **Read API + Swagger + demo-скрипт (выбран).** Соответствует сервисной
   архитектуре, не тянет frontend и не размывает границы.
2. Отдельный SPA/страница — лишний объём для ДЗ, ничего не доказывает про
   консистентность.

## 5. Архитектура

```text
клиент (curl / scripts)
  │  JWT
  ├──────────────► chat:8000 ─────────────────────────────┐
  │                   │  REST v1 (JWT)                     │
  │                   ├── Tarantool-1/2 (messages,         │
  │                   │   read_state, counter_outbox)     │
  │                   │                                    │
  │                   └── counter:8000 (X-Service-Token)   │
  │                              ▲                         │
  │                              │                         │
  ├── nginx:8080 ──► app:8000 ───┘ (posts: ±1, best-effort)│
  │      (JWT)                                             │
  │                                                        │
  └── nginx:8081 ──► counter:8000 ◄── counter-relay ───────┘
         (service token)                 (читает outbox
                                          Tarantool)

counter ──► counter-redis (кэш чтений)
   │
   └──────► counter-db (PostgreSQL: counters + журнал команд)
```

Ключевые свойства:

- `counter` не публикует порты; снаружи — только через Nginx `:8081`.
- `counter` не импортирует `chat`, `main` или `database.py`; единственная общая
  часть — тонкий HTTP-клиент `counter_client.py`, которым пользуются
  производители.
- `chat` остаётся владельцем сообщений и read state; `counter` не знает, что
  означает ключ `unread:...`.
- `counter-db` и `counter-redis` — отдельные контейнеры и volume.

## 6. Модель данных counter-db

`counter/init.sql` (идемпотентно, монтируется в `docker-entrypoint-initdb.d`):

```sql
CREATE TABLE IF NOT EXISTS counters (
    namespace  text        NOT NULL,
    key        text        NOT NULL,
    value      bigint      NOT NULL DEFAULT 0,
    version    bigint      NOT NULL DEFAULT 0,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (namespace, key)
);

CREATE TABLE IF NOT EXISTS counter_commands (
    idempotency_key text PRIMARY KEY,
    payload_hash    text        NOT NULL,
    payload         jsonb       NOT NULL,
    response        jsonb,
    created_at      timestamptz NOT NULL DEFAULT now(),
    completed_at    timestamptz
);

CREATE INDEX IF NOT EXISTS counter_commands_created_idx
    ON counter_commands (created_at);
```

- `counters.value` — `bigint`, отрицательные значения разрешены (generic-счётчик;
  для unread UI показывает `max(0, value)`).
- `version` увеличивается на каждой успешной мутации; используется для
  versioned-заполнения кэша и CAS при reconciliation.
- `counter_commands` — журнал идемпотентности и одновременно журнал шагов саги.
  `payload_hash` защищает от повторного использования ключа с другим телом
  команды.
- Ретеншн журнала: в лаборатории не чистится; в проде — партиционирование/TTL
  (отмечено в ограничениях).

## 7. API counter-сервиса

Все `/v1`-эндпоинты требуют заголовок `X-Service-Token: <COUNTER_API_TOKEN>`;
`/healthz` и `/metrics` открыты.

| Метод | Путь | Назначение |
| --- | --- | --- |
| GET | `/healthz` | liveness |
| GET | `/metrics` | Prometheus |
| GET | `/v1/counters/{namespace}/{key}` | одно значение |
| GET | `/v1/counters?namespace=...&keys=a,b` | batch-чтение (до 100 ключей) |
| GET | `/v1/counters?namespace=...&prefix=...` | листинг (до 1000) |
| POST | `/v1/counters/apply` | batch инкрементов/декрементов, атомарно |
| POST | `/v1/counters/{namespace}/{key}/increment` | удобная обёртка над apply |
| PUT | `/v1/counters/{namespace}/{key}` | установка значения (reconciliation) |

### 7.1. Форматы

`POST /v1/counters/apply`:

```json
{
  "idempotency_key": "5f0c...",
  "operations": [
    {"namespace": "unread", "key": "42:3:7", "delta": 1},
    {"namespace": "unread", "key": "42:total", "delta": 1}
  ]
}
```

Ответ:

```json
{
  "results": [
    {"namespace": "unread", "key": "42:3:7", "value": 5, "version": 12},
    {"namespace": "unread", "key": "42:total", "value": 9, "version": 31}
  ]
}
```

- Все операции одной команды применяются в одной транзакции: либо всё, либо
  ничего.
- `idempotency_key` обязателен, 1..128 символов, регистрозависим (opaque).
  Повтор с тем же телом возвращает сохранённый ответ; повтор с другим телом —
  `409`. Нормализация ключей счётчиков выполняется до вычисления
  `payload_hash`, поэтому `User42` и `user42` в повторной команде считаются
  одним и тем же телом.
- `delta` — целое, `-1_000_000_000..1_000_000_000`.

`PUT /v1/counters/{namespace}/{key}`:

```json
{"value": 0, "idempotency_key": "reconcile-...", "expected_version": 12}
```

- `expected_version` опционален; при несовпадении — `409` с текущим значением.
- Используется reconciliation-скриптом и ручными исправлениями.

`GET /v1/counters?namespace=unread&keys=42:3:7,42:total` возвращает элементы в
порядке ключей; отсутствующий счётчик — `value=0, version=0, exists=false`.
Каждый ключ из `keys` и `prefix` канонизируется в нижний регистр до запроса;
в ответе возвращается канонический `key`. Листинг по `prefix` — литеральное
сравнение префикса (`left(key, N) = prefix`), а не `LIKE`, чтобы `_`/`%` в
ключах не превращались в wildcard.

### 7.2. Валидация и коды

- `namespace`: `^[a-z][a-z0-9_.-]{0,63}$` (только нижний регистр).
- `key`: 1..200 символов из `[A-Za-z0-9_.:-]` (без запятых и слэшей, чтобы
  ключи безопасно передавались в path и в `keys=a,b`); в URL — URL-encoded.
- **Ключ регистронезависим.** На входе API (path, batch `keys`, `prefix`,
  тело apply) он приводится к канонической нижней форме `key.lower()` — так же,
  как `_valid_post_id` в `main.py` канонизирует UUID через `str(UUID(...))`.
  В БД, кэше, ответах и reconciliation хранится/используется только нижняя
  форма: `User42` и `user42` — один и тот же счётчик. `namespace` и
  `idempotency_key` этой нормализации не подвергаются (namespace и так только
  lowercase, idempotency_key — opaque-строка).
- `401` — нет/неверный service token.
- `409` — конфликт идемпотентности или `expected_version`.
- `422` — невалидное тело/параметры.
- `503` — counter-db недоступна (Redis сам по себе 503 не даёт).

## 8. Чтения и кэш

- Ключ кэша: `counter:{namespace}:{key}`, Redis hash `{value, version}`.
- Cache-aside:
  1. `HMGET` из Redis;
  2. при промахе — `SELECT` из PostgreSQL;
  3. заполнение через Lua: записать, только если `version` не меньше текущей в
     кэше (защита от гонки «промах → старый SELECT → запись поверх свежего»).
- TTL — `COUNTER_CACHE_TTL=300` секунд; память ограничена активными ключами.
- После успешного коммита записи кэш обновляется тем же versioned-Lua; при
  ошибке Redis ключ удаляется (инвалидация), следующее чтение поднимет из БД.
- Batch-чтение: pipeline `HMGET`, недостающие — один SQL `WHERE (namespace,
  key) IN (...)`, затем pipeline заполнения.
- Redis недоступен: circuit breaker на 5 секунд, чтения идут в PostgreSQL,
  пишутся метрики `counter_cache_failures_total`, сервис не отвечает 503.
- PostgreSQL недоступна: чтения могут быть обслужены из кэша (stale), записи —
  `503`; производитель повторит по outbox/ретраю.

## 9. Запись: идемпотентность и транзакции

Алгоритм `apply`:

1. Открыть транзакцию.
2. `INSERT INTO counter_commands (idempotency_key, payload_hash, payload)
   VALUES (...) ON CONFLICT (idempotency_key) DO NOTHING RETURNING idempotency_key`.
3. Если строка не вставлена, значит ключ уже есть: дождаться коммита
   конкурирующей транзакции (поведение `ON CONFLICT`), прочитать
   `payload_hash`/`response`; при другом hash — `409`, иначе вернуть
   сохранённый ответ.
4. Если ключ захвачен нами: для каждой операции
   `INSERT ... ON CONFLICT (namespace,key) DO UPDATE SET value = counters.value +
   EXCLUDED.value, version = counters.version + 1, updated_at = now()
   RETURNING value, version`.
5. Записать `response`, `completed_at`, закоммитить.
6. После коммита обновить/инвалидировать кэш.

Свойства:

- повтор команды не меняет значение (ровно один эффект);
- конкурирующие команды на один счётчик сериализуются на строке PostgreSQL;
- падение между шагами 4 и 5 откатывает транзакцию, ключ освобождается;
- batch атомарен.

## 10. SAGA: сквозные сценарии

### 10.1. Отправка сообщения (основной сценарий)

Оркестратор — чат-сервис.

1. **T1 (локальная транзакция, Tarantool).** `dialog_send` вставляет сообщение
   и строку `counter_outbox` с операциями `+1` для
   `unread:{recipient}:{dialog_id}` и `unread:{recipient}:total`. Обе записи
   фиксируются атомарно.
2. **T2 (участник, counter).** Relay читает outbox и вызывает
   `POST /v1/counters/apply` с `idempotency_key = event_key`.
3. **T3 (локальная транзакция, Tarantool).** Relay помечает outbox-строку
   `sent`.
4. При сбое T2 — retry с экспоненциальной задержкой; counter дедуплицирует по
   ключу. Сообщение уже видно получателю, поэтому откатывать T1 не нужно:
   выбранная модель — at-least-once + сходимость.
5. Компенсация для будущего удаления сообщения — обратная операция `-1`;
   в текущем ДЗ удаления сообщений нет, но механика описана и используется
   для read/delete-сценариев.

### 10.2. Отметка прочитанного

1. **T1 (Tarantool).** `dialog_mark_read` обновляет `read_state.last_read_id`,
   считает `k` — сколько сообщений собеседника попало в прочитанный диапазон,
   и вставляет outbox с `-k` для диалога и `-k` для total.
2. **T2.** Relay применяет декременты идемпотентно.
3. Если T2 не прошёл, счётчик остаётся завышенным до повтора; это допустимая
   eventual consistency, UI показывает значение из counter.
4. Если клиент повторно отмечает тот же диапазон, `k=0`, команда не создаётся
   (или создаётся no-op) — повтор не уменьшает счётчик дважды.

### 10.3. Создание/удаление поста (второй производитель)

1. `POST /post/create`: T1 — вставка поста в Citus; T2 — `+1` в `posts:{author}`
   с ключом `post:{post_id}:create` (best-effort, короткий таймаут).
2. `PUT /post/delete/{id}`: T1 — удаление поста; T2 — `-1` с ключом
   `post:{post_id}:delete`.
3. Если T2 не удался, запрос пользователя не падает: пост — источник истины,
   счётчик чинится reconciliation-скриптом. Это осознанный компромисс: для
   постов не строится отдельный outbox, чтобы не усложнять стенд; чат —
   эталонный SAGA-путь с outbox.

### 10.4. Исторические данные при внедрении

Стенд уже содержит сообщения и посты, а `read_state` и счётчики появляются
вместе с этой веткой. Правило миграции:

- **История считается прочитанной.** Если для диалога нет `read_state`, его
  baseline — максимальный id сообщения в диалоге на момент первой операции;
  `dialog_unread`/`dialog_unread_all` для такого диалога возвращают 0.
- При первом новом сообщении в диалог `dialog_send` атомарно создаёт
  `read_state` получателя с baseline = последний id до вставки и затем
  вставляет сообщение; новое сообщение становится непрочитанным (+1), старая
  история — нет.
- `dialog_mark_read` без `read_state` также инициализирует baseline текущим
  максимумом и возвращает `marked=0`, а не декрементит историю.
- Поэтому отдельный backfill unread не нужен: счётчики стартуют с 0 и
  отражают только новые события. Это осознанное правило стенда; в отчёте
  отмечено, что для реального внедрения нужен продуктовый выбор «история
  прочитана/не прочитана».
- Posts-счётчики историю не видят; чтобы показать реальные числа на демо-
  пользователе, после деплоя запускается
  `reconcile_counters.py --namespace posts --user-id N --fix` (или `--all`).

### 10.5. Гарантия консистентности

- Счётчик — производное значение; источник истины — сообщения/read_state
  (для unread) и таблица `posts` (для posts).
- Инкременты/декременты коммутативны, поэтому порядок доставки не важен;
  временно возможны отрицательные значения при гонке read/send, UI клампит
  `max(0, value)`.
- Reconciliation периодически/по команде пересчитывает реальное значение и
  выставляет его через `PUT` с `expected_version`; расхождение до починки
  видно в отчёте и выводе `reconcile_counters.py` (`counter_drift`).
- Итоговая гарантия — eventual consistency с ограниченным временем сходимости
  (retry relay + запуск сверки); strong consistency не заявляется.

## 11. Outbox и relay

### 11.1. Tarantool-схема

Добавляются идемпотентно (для существующих volume):

- `read_state`: `{user_id, dialog_id, last_read_id, updated_at}`,
  primary `[user_id, dialog_id]`.
- `counter_outbox`: `{id, event_key, payload, status, attempts,
  next_attempt_at, last_error, created_at}`, primary `id`,
  secondary `[status, next_attempt_at]`.
- `messages` получает вторичный индекс `recipient` `[recipient_id, id]` для
  подсчёта unread при сверке.

UDF:

- `dialog_send` — сообщение + outbox (атомарно);
- `dialog_mark_read` — read_state + outbox-декременты;
- `dialog_unread` — фактическое число непрочитанных в диалоге;
- `dialog_unread_all` — список по всем диалогам пользователя:
  `{dialog_id, peer_id, unread, last_read_id}` (для fallback/reconciliation;
  O(n), не hot path). Именно он даёт сверке и список диалогов, и фактическое
  значение для каждого, а не только total;
- `counter_outbox_pending(limit)`, `counter_outbox_pending_count()`,
  `counter_outbox_mark(...)`.
- Новые space/sequence/индексы и функции создаются идемпотентно (для уже
  существующих volume); роль `dialog` получает `read,write` на новые space,
  `write` на sequence и `execute` на новые UDF — иначе relay/mark-read
  упрутся в права.

### 11.2. Relay

Отдельный сервис `counter-relay` (тот же образ, команда `python -m chat.relay`):

- один экземпляр; читает pending-строки с обоих узлов Tarantool;
- вызывает counter `apply` с `idempotency_key = event_key`;
- успех → `status=sent`; retryable-ошибка → `attempts+1`, `next_attempt_at`
  с backoff (1, 2, 4, 8, 16, 30 с, jitter), `last_error`;
- после `COUNTER_RELAY_MAX_ATTEMPTS=20` или non-retryable 4xx (например, 409
  idempotency conflict) — `status=failed` (DLQ): строка больше не выбирается,
  метрика `counter_outbox_failed`, разбор вручную/сверкой;
- crash между отправкой и отметкой безопасен: повтор дедуплицируется counter;
- метрики на `:9101`: `counter_outbox_pending`, обработанные/ошибки;
- масштабирование relay (несколько экземпляров) — не-цель; в проде нужны
  партиционирование/лизы.

## 12. Интеграция с чатом

### 12.1. API

- `POST /v1/dialogs/{user_id}/read` body `{"last_read_id": 123}` (или `null` —
  отметить всё текущее). Ответ: `{"last_read_id": 123, "marked": 5}`.
  `400` — id не из этого диалога; `404` — получатель не найден.
- `GET /v1/dialogs/{user_id}/unread` → `{"unread": 3, "source": "counter"}`.
  При недоступном counter — фактический подсчёт из Tarantool,
  `source="actual"`.
- `GET /v1/users/me/unread` → `{"unread": 7, "source": ...}` (total).
- Старый API `/dialog/*` не меняется.
- При `DIALOGS_BACKEND=postgres` (режим сравнения прошлого ДЗ) новые
  read/unread-эндпоинты отвечают `501 Not Implemented` с явным текстом
  «counter integration requires DIALOGS_BACKEND=tarantool». Send/list
  baseline работают как раньше; второй SQL-путь для счётчиков не пишем.

### 12.2. Клиент counter

`counter_client.py` (корень проекта): `apply`, `get_many`, `get_one`, `set`,
таймауты, `X-Service-Token`, исключение `CounterUnavailable`. Используется
чатом, relay и монолитом. Доменных знаний не содержит.

### 12.3. Поведение при недоступном counter

- Отправка сообщения не зависит от counter: outbox копится, relay догоняет.
- Чтение unread: fallback на фактический подсчёт из Tarantool.
- Отметка read: локальная транзакция проходит, outbox ждёт.
- Если недоступен Tarantool — штатные 503 чата, как раньше.

## 13. Интеграция с постами

- В `create_post`/`delete_post` после коммита — best-effort вызов counter с
  идемпотентным ключом и таймаутом `COUNTER_TIMEOUT` (0.5–1 с).
- Ошибка логируется и инкрементит метрику `counter_sync_failed_total`, но не
  ломает создание/удаление поста.
- `scripts/reconcile_counters.py --namespace posts` пересчитывает
  `COUNT(*) FROM posts GROUP BY author_user_id` и чинит значения.
- Это доказывает, что один и тот же counter-сервис обслуживает второй домен
  без изменений в себе.
- Сверка постов запускается только после паузы (команда create/delete
  короткая и best-effort), чтобы не перезаписать значение, пока вызов ещё
  летит; в отчёте это оговорено.

## 14. Reconciliation

`scripts/reconcile_counters.py`:

- `--namespace unread --user-id N [--fix]` — читает `dialog_unread_all(N)` из
  Tarantool (список диалогов + фактический unread каждого), сравнивает с
  counter batch-чтением по каждому `unread:{N}:{dialog_id}` и по
  `unread:{N}:total`, печатает drift; с `--fix` выставляет `PUT` с
  `expected_version` (при 409 — повторное чтение и CAS). Чинятся и
  per-dialog, и total.
- `--namespace posts [--user-id N] [--fix]` — сравнивает с `COUNT(*)` из Citus.
- Вывод — JSON/таблица: `checked`, `drifted`, `fixed`, `details`; exit code 1,
  если drift остался после прогона без `--fix`. `counter_drift` — это поле
  вывода/отчёта, а не live-метрика counter-сервиса: у сервиса нет доступа к
  источникам истины. Живой Prometheus-метрики drift в этом ДЗ нет (при
  необходимости её можно позже пушить через Pushgateway).
- **Перед сверкой outbox должен быть раздренирован.** Иначе сценарий
  «increment ещё в outbox → сверка выставила абсолютное значение → relay
  применил increment» даст двойной учёт. Скрипт по умолчанию ждёт, пока
  `counter_outbox` не опустеет (с таймаутом и флагом `--no-wait` для
  аварийного ручного режима); для постов — выдерживает паузу больше
  `COUNTER_TIMEOUT` и не запускается одновременно с созданием постов.
- В отчёте: сценарий «испортили счётчик → сверка нашла → починила».

## 15. Отказоустойчивость и деградация

| Отказ | Поведение |
| --- | --- |
| Реплика `counter` убита | Nginx `resolve`/health-check уводит трафик; клиент не видит ошибок |
| `counter-redis` недоступен | circuit breaker, чтения из PostgreSQL; latency растёт, ошибок нет |
| `counter` недоступен | чат пишет outbox, сообщения сохраняются; relay догоняет после старта; чтение unread — fallback |
| `counter-db` недоступен | чтения из кэша (stale), записи 503; producers повторяют |
| `counter-relay` упал | outbox не теряется; после рестарта pending-строки доставляются |
| Гонка read/send | коммутативные дельты; временный отрицательный unread, UI клампит; сверка сходится |

Таймауты: HTTP-клиент counter — `COUNTER_TIMEOUT` (2 с), Redis — connect/socket
0.5/1 с, PostgreSQL — `connect_timeout`, statement timeout на уровне пула
(по возможности). Retry — только у producers/relay, не внутри counter.

## 16. Безопасность

- `X-Service-Token` для service-to-service; сравнение через `hmac.compare_digest`.
- Публичные чтения — через чат с JWT; counter наружу не публикует порты, только
  Nginx `:8081` для отладки/нагрузки.
- Ключи/namespace не интерпретируются как SQL; только параметризованные
  запросы; лимиты длины.
- Лабораторные упрощения (статический token, креды в compose) — в отчёте.

## 17. Наблюдаемость

Counter `/metrics`:

- `counter_requests_total{op,status}`;
- `counter_cache_hits_total`, `counter_cache_misses_total`,
  `counter_cache_failures_total`;
- `counter_apply_seconds` (histogram);
- `counter_command_duplicates_total`.

`counter_drift` в этот список не входит: это результат офлайн-скрипта сверки
(поле JSON/отчёта), а не метрика сервиса. См. раздел 14.

Relay `:9101`:

- `counter_outbox_pending` (gauge по узлам);
- `counter_outbox_processed_total`, `counter_outbox_errors_total`,
  `counter_outbox_failed`.

Prometheus: job `counter` через DNS SD (как `chat`), job `counter-relay`
static/DNS. Grafana-дашборд — опционально; для сдачи достаточно метрик и
отчёта.

## 18. Конфигурация и деплой

Новые сервисы compose:

- `counter-db` — `postgres:17-alpine`, БД `counters`,
  `counter/counter`, volume `counter_db_data`, init `counter/init.sql`,
  healthcheck `pg_isready`.
- `counter-redis` — `redis:7-alpine`, `--save "" --appendonly no`,
  healthcheck `redis-cli ping`.
- `counter` — `build: .`, `uvicorn counter.main:app`, без публикуемых портов,
  env `COUNTER_DB_*`, `COUNTER_REDIS_URL`, `COUNTER_API_TOKEN`,
  `COUNTER_CACHE_TTL`, `COUNTER_DB_POOL_MAX`; healthcheck `/healthz`;
  `depends_on` counter-db/counter-redis healthy.
- `counter-relay` — `build: .`, `python -m chat.relay`, env Tarantool +
  `COUNTER_URL`/`COUNTER_API_TOKEN`; зависит от Tarantool healthy и counter
  started; healthcheck/metrics `:9101`.
- `nginx` — второй listener `8081` и upstream `counter_backend` с
  `resolver`/`resolve`/`zone`, `proxy_next_upstream`, `X-Upstream`; публикует
  `8081:8081`.
- `chat` — env `COUNTER_URL`, `COUNTER_API_TOKEN`, `COUNTER_TIMEOUT`;
  зависит от counter `service_started` (не healthy, чтобы стартовать при
  недоступном counter).
- `app` — env `COUNTER_URL`, `COUNTER_API_TOKEN`, `COUNTER_TIMEOUT`; без
  жёсткой зависимости от counter.
- Prometheus — job `counter` (DNS SD, порт 8000) и `counter-relay` (9101).

README (локальные адреса):

- counter через Nginx: `http://localhost:8081` (внутренний API, service token);
- chat: `http://localhost:8100`;
- counter-db/counter-redis — без host-портов, доступ через `docker compose exec`;
- порядок запуска, проверки, нагрузка, chaos, сверка.

## 19. Проверки, нагрузка, chaos

### 19.1. Тесты

- `tests/test_counter_store.py`: идемпотентность, batch-атомарность, CAS,
  отрицательные значения, fallback кэша, ошибки БД.
- `tests/test_counter_app.py`: auth, валидация, форматы, 409/503, health/metrics;
  регистронезависимость ключей: `User42`, `user42` и `USER42` в path/batch/
  prefix читают и пишут один счётчик, ответ содержит канонический `user42`.
- `tests/test_chat_unread.py`: отправка/чтение/отметка, fallback counter,
  outbox-события (фейки store/counter).
- `tarantool/dialog_test.lua`: новые UDF (send-outbox, mark-read, unread,
  outbox pending/mark) — TAP на каждом узле; cleanup теста удаляет созданные
  outbox-строки, чтобы не кормить relay фейковыми пользователями.
- `scripts/verify_counters.py`: сквозные сценарии на стенде:
  1. регистрация A/B, отправка сообщений, unread растёт;
  2. отметка read, unread=0, total;
  3. повторная команда/повтор read не меняет значение дважды;
  4. generic namespace: posts ±1;
  5. batch, листинг, 401, регистронезависимость ключей;
  6. reconciliation: порча значения → сверка → 0 drift;
  7. counter недоступен: сообщение сохраняется, после старта счётчик догоняет
     (сценарий с остановкой counter).
- Существующие тесты/verify прошлых ДЗ должны проходить.

### 19.2. Нагрузка

`scripts/counter_load.py`:

- режим `service`: 90% batch-чтений / 10% apply через Nginx `:8081`,
  per-second CSV: `ts,rps,p50_ms,p95_ms,errors,cache_hits,cache_misses`;
- режим `chat`: end-to-end send/read/unread через чат, проверка сходимости;
- read-heavy профиль, 8–16 потоков, 60–120 с; цель — тысячи RPS чтений,
  p95 в разумных пределах, `errors=0`;
- сравнение «cache on/off» (остановить counter-redis или выключить кэш env)
  для отчёта.

### 19.3. Chaos

1. `docker kill -s KILL` одной реплики counter под нагрузкой (`--scale
   counter=3`) — Nginx retry, errors=0.
2. Остановить `counter-redis` под нагрузкой — fallback на БД, errors=0.
3. Остановить `counter` — чат принимает сообщения (outbox), после старта
   counter+relay счётчики сходятся; `verify_counters.py` подтверждает.
4. Испортить счётчик SQL-ом — reconciliation находит drift и чинит.
5. `docker compose ps`, HAProxy/Nginx логи — в evidence.

## 20. Отчёт и README

Отчёт `docs/reports/report_counters.md`:

1. Цель и место сервиса в архитектуре (схема).
2. Выбранный паттерн консистентности: SAGA (оркестрация), шаги, компенсации,
   идемпотентность, outbox, reconciliation; почему не 2PC/strong consistency.
3. Generic-модель `(namespace, key)`, низкая связность, два производителя.
4. Обоснование отдельных `counter-db` и `counter-redis` (решение пользователя).
5. API, модель данных, кэш, деградация.
6. Условия экспериментов, нагрузка (RPS/p95/errors/cache hit ratio), chaos.
7. Результаты сверки, ограничения, production notes (retention, relay
   scaling, auth, HA).
8. Ссылки на конфиги/скрипты.

README — раздел «ДЗ „Сервис счётчиков“» с локальными командами, без адресов
стенда.

## 21. Риски и ограничения

- Eventual consistency: окно расхождения до relay/сверки; честно фиксируется.
- `dialog_unread_all` — O(n) по сообщениям пользователя; только сверка/fallback.
- Relay — один экземпляр; несколько требуют локов/партиционирования.
- Журнал идемпотентности растёт; в проде — retention/партиционирование.
- Posts counter — best-effort без outbox; чинится сверкой.
- Postgres-baseline чата не участвует в SAGA (режим сравнения прошлого ДЗ);
  новые read/unread-эндпоинты в нём отвечают 501.
- История сообщений при внедрении считается прочитанной (baseline = max id);
  это правило стенда, а не продуктовое требование.
- `dialog_unread_all` — O(n) по сообщениям пользователя; только сверка/fallback.
- `counter_drift` — офлайн-результат сверки, не live-метрика.
- Лабораторные креды/статический service token; в проде — секреты/mTLS.
- Redis без persistence; потеря кэша не теряет данные, только прогревает заново.

## 22. Что решено и что оставлено исполнителю

**Решено с пользователем**

- Generic-сервис, не привязанный к диалогам; ключи задают производители.
- Оркестрированная SAGA по REST.
- Отдельные `counter-db` и `counter-redis`, обоснование — в отчёте.
- Ветка от `hw-fault-tolerance`; работа на DockerHost, документация — localhost.

**Решения дизайна (принимаются как есть)**

- PostgreSQL durable + Redis cache-aside с versioned-заполнением.
- `counter-relay` как отдельный сервис, outbox в Tarantool.
- Второй производитель — посты (best-effort + сверка).
- Read API + Swagger + скрипт вместо frontend.
- Сверка чинит и per-dialog, и total (`dialog_unread_all` отдаёт список диалогов).
- История сообщений считается прочитанной; read_state инициализируется
  baseline-ом при первой операции, backfill unread не нужен.
- Postgres-baseline: новые read/unread-эндпоинты — 501, старые send/list без
  изменений.
- Ключи — `[A-Za-z0-9_.:-]`, без запятых/слэшей; на входе канонизируются в
  нижний регистр (как UUID в `_valid_post_id`); листинг по prefix — литеральный.
- `counter_drift` — поле вывода сверки, не Prometheus-метрика.

**Оставлено исполнителю**

- Точные имена метрик/полей, форматирование CSV, структура тестов.
- Детали backoff/jitter и пороги circuit breaker.
- Набор и длительность нагрузочных/chaos-прогонов в пределах раздела 19.
- Оформление диаграммы и таблиц отчёта.
