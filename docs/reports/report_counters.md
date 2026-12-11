# Отчёт по ДЗ «Сервис счётчиков»

В рамках работы над ДЗ был разработан сервис `counter` — stateless-приложение на FastAPI: хранит целочисленные счётчики в PostgreSQL, кэширует горячие чтения в Redis и принимает идемпотентные команды от производителей. Согласованность с источниками истины держится на оркестрированной SAGA: чат одной транзакцией Tarantool пишет сообщение и событие для счётчика, relay доставляет событие, а сверка по команде исправляет расхождения. В базовом прогоне на стенде сервис обработал 64 091 запрос за 90 секунд без ошибок; отдельно проверены kill реплики, остановка Redis, остановка counter вместе с relay и порча значения с последующей починкой механизмом сверки.

## Постановка цели

Цель, которую я поставил перед собой - разработать и встроить высоконагруженный доменно-нейтральный сервис счётчиков, который:

- хранит и отдаёт целочисленные значения по паре `(namespace, key)` - такая реализация была выбрана для того, чтобы обеспечить доменную нейтральность и возможность переиспользования в разных блоках приложения;
- сводит счётчик с реальным состоянием через SAGA, outbox и сверку;
- обслуживает несколько независимых производителей без знания их доменной модели, хранит данные в разрезе разных доментов а также обеспечивает обслуживание массовых запросов потребителей с достаточной скоростью, за счёт кеширования в Redis;
- масштабируется репликами; отказы Redis/PostgreSQL разобраны в разделе 4.3.

## Архитектура решения

![Принципиальная схема сервиса](img/counter-service-architecture.png)
Основные компоненты:

| Компонент | Роль |
| --- | --- |
| `counter/main.py` | FastAPI: `/v1` API, service token, `/healthz`, `/metrics` |
| `counter/store.py` | идемпотентные команды, batch-транзакции, CAS, cache-aside, листинг |
| `counter/cache.py` | Redis-кэш с versioned-заполнением и circuit breaker |
| `counter/db.py` | отдельный пул `counter-db` с блокирующим checkout |
| `counter/init.sql` | идемпотентная схема `counters` и `counter_commands` |
| `chat/store.py`, `chat/relay.py` | `read_state`, `counter_outbox`, доставка событий в counter |
| `counter_client.py` | общий HTTP-клиент производителей, без доменных знаний |
| `nginx :8081` | внешняя точка входа counter: resolver, retry, `X-Upstream` |

Сервис не публикует host-портов: `counter` доступен снаружи только через Nginx `http://localhost:8081`, а `counter-db`/`counter-redis` — только внутри compose-сети. Это отделяет внутренний service-to-service API от пользовательского трафика.

## Встраивание в имеющийся проект

![Схема места counter в стеке](img/counters-architecture.png)

Рис. 2. Размещение `counter` в стеке

Производители (producers):

- вызов legacy метода `/dialog/*` на `app` параллельно с фиксацией состояния поста, отправляет POST на сервис `counter` для инкремента или декремента счётчика непрочитанных постов.
- обращение к методу `/v1/dialogs/*` в `chat` тоже отправляет событие фиксации нового значения счётчика личных сообщений через `counter-relay`.

Счётчики живут в отдельном `counter` с `counter-db`/`counter-redis`; снаружи — Nginx `:8081`.

Потребители:

- `chat` отдаёт значение счётчика непрочтённых клиенту
- `show_counters.py` и `reconcile_counters.py` читают counter напрямую.

Маршруты с цветовой индикацией: синий — GET, красный — POST/PUT, запись и события, зелёный — чтение/ответ. Пунктир — вспомогательный поток: best-effort запись постов, outbox/relay и fallback GET в БД. У `counter` GET идёт cache-aside: сплошная синяя стрелка к `counter-redis`, сплошная зелёная — ответ из кэша; при промахе или недоступном Redis — пунктирные синяя и зелёная стрелки к `counter-db`
и обратно.

Пример:

`POST /post/create` от клиента (красная стрелка) приходит в `app`; `app` best-effort обновляет `posts ±1` в counter.
`POST post.deleted` инвалидирует ленту и best-effort уменьшает счётчик. 
Для legacy `/dialog/send` цепочка другая:
app &rarr; chat &rarr; Tarantool &rarr; outbox &rarr; relay &rarr; counter.

`POST /v1/dialogs/.../messages` одной транзакцией пишет
сообщение и `counter_outbox` в Tarantool, а relay доставляет событие
в counter.

## Устройство счётчика

Счётчик представляет собой  `(namespace, key)` &rarr; `bigint` плюс `version` для оптимистичной блокировки и версионного кэша. `counter` не импортирует код чата, не ходит в Tarantool и не знает,
что означает ключ: он принимает namespace, ключ и целочисленную дельту. Такая организация позволяет обеспечить низкую связность сервиса и простое встраивание в работу новых сервисов, при необходимости.

Обслуживаемые компоненты:

| Производитель | Namespace | Ключ | Смысл |
| --- | --- | --- | --- |
| Чат | `unread` | `{user_id}:{dialog_id}` | непрочитанные в диалоге |
| Чат | `unread` | `{user_id}:total` | суммарно непрочитанные |
| Монолит (посты) | `posts` | `{user_id}` | число постов автора |

Правила модели:

- `namespace` — `^[a-z][a-z0-9_.-]{0,63}$`; `key` — 1..200 символов из диапазона символов  `[A-Za-z0-9_.:-]`, без запятых и слэшей (безопасно для path и `keys=a,b`);
- ключ регистронезависим: на входе API он приводится к нижнему регистру, в БД, кэше  и ответах хранится каноническая форма (`User42` &rarr; `user42`); `namespace` и
  `idempotency_key` не нормализуются;
- `value` — `bigint`, отрицательные значения допустимы; UI чата клампит
  `max(0, value)`;
- `version` растёт на каждой успешной мутации и используется для CAS и защиты кэша
  от записи устаревшего значения.

Связность держится на контракте: производитель выбирает namespace/key и
идемпотентный ключ, counter гарантирует ровно один эффект команды; общих таблиц у них
нет. Добавление `photos:{user_id}` или `feed:{user_id}` не требует изменений
в counter. Два производителя — чат (основной SAGA-путь с outbox) и посты
(best-effort, чинится сверкой) — показывают, что сервис переиспользуется без
доменных веток.

## 3. Почему отдельные `counter-db` и `counter-redis`

Отдельные контейнеры и volume — решение пользователя (дизайн, раздел 4.3).
Общие PostgreSQL/Redis социальной сети не используются:

- **Изоляция отказов.** Падение социальной БД или кэша не роняет счётчики, и наоборот;
  тяжёлая нагрузка на счётчики не вытесняет ключи ленты и не съедает соединения app.
- **Независимые лимиты и масштабирование.** У `counter-db` свой пул соединений
  (`COUNTER_DB_POOL_MAX`) и `max_connections`, у `counter-redis` — свой TTL и
  независимая настройка eviction; каждый компонент настраивается и масштабируется
  отдельно, `counter-db` бэкапится отдельно.
- **Общих схем и ключей нет.** Таблицы, индексы и имена ключей не пересекаются;
  counter не может прочитать или испортить данные социальной сети.
- **Схема принадлежит counter-сервису.** `counters`/`counter_commands`, их миграции
  и retention не затрагивают остальной стек.

Цена решения — два дополнительных контейнера, отдельный volume `counter_db_data`,
бэкапы и мониторинг.
В лаборатории оба контейнера живут на одном Docker-хосте, поэтому физический отказ
хоста остаётся общей точкой отказа; изоляция действует на уровне сервисов, схем,
пулов и ключей. Для production это компенсируется отдельными backup/HA-политиками.

## 4. API, модель данных и кэш

### 4.1. Эндпоинты

Все `/v1`-эндпоинты требуют `X-Service-Token`; `/healthz` и `/metrics` открыты.

| Метод | Путь | Назначение |
| --- | --- | --- |
| GET | `/healthz` | liveness |
| GET | `/metrics` | Prometheus |
| GET | `/v1/counters/{namespace}/{key}` | одно значение; отсутствующий — `value=0`, `exists=false` |
| GET | `/v1/counters?namespace=...&keys=a,b` | batch-чтение до 100 ключей, порядок сохраняется |
| GET | `/v1/counters?namespace=...&prefix=...` | листинг до 1000, литеральное сравнение префикса |
| POST | `/v1/counters/apply` | batch инкрементов/декрементов, атомарно |
| POST | `/v1/counters/{namespace}/{key}/increment` | обёртка над apply для одного ключа |
| PUT | `/v1/counters/{namespace}/{key}` | установка значения (reconciliation) с CAS |

Коды: `401` — нет/неверный service token, `409` — конфликт идемпотентности или
`expected_version`, `422` — невалидное тело/параметры, `503` — недоступна
`counter-db` (недоступность Redis сама по себе 503 не даёт).

Потребители счётчиков:

- `chat` читает `unread` для `/v1/dialogs/{id}/unread` и `/v1/users/me/unread`;
  клиент получает значение через chat, а не напрямую из counter;
- `scripts/show_counters.py` читает значения для отображения;
- `scripts/reconcile_counters.py` читает `fresh=1` для сверки;
- `app` счётчики не читает: он только пишет `posts:{author}` best-effort.

### 4.2. Модель данных и идемпотентность

```sql
counters(namespace, key, value bigint, version bigint, updated_at,
         PRIMARY KEY (namespace, key))
counter_commands(idempotency_key PRIMARY KEY, payload_hash, payload jsonb,
                 response jsonb, created_at, completed_at)
```

`apply` открывает транзакцию и вставляет `idempotency_key` в `counter_commands` с
`ON CONFLICT DO NOTHING`:

1. ключ захвачен нами — все операции применяются UPSERT-ами в одной транзакции,
   сохраняется `response`, транзакция коммитится;
2. ключ уже есть — читается `payload_hash`; при другом теле возвращается `409`,
   при том же — сохранённый ответ, значение не меняется;
3. падение между изменением счётчиков и записью ответа откатывает транзакцию,
   ключ освобождается, повтор безопасен.

Поэтому batch атомарен, повтор команды даёт ровно один эффект, а конкурентные
команды на один счётчик сериализуются на строке PostgreSQL.

### 4.3. Кэш и деградация

- Ключ кэша — `counter:{namespace}:{key}`, значение — Redis hash `{value, version}`,
  TTL `COUNTER_CACHE_TTL=300` секунд.
- Чтение — cache-aside: `HMGET`; промах &rarr; `SELECT` из PostgreSQL &rarr; заполнение через
  Lua, которое пишет значение, только если `version` не меньше уже лежащей в кэше.
  Это защищает от гонки «промах &rarr; старый SELECT &rarr; запись поверх свежего».
- Запись после коммита обновляет кэш тем же versioned-Lua. Если заполнение не
  удалось или breaker уже открыт, ключи запоминаются в dirty-наборе: при первой
  cache-операции после закрытия breaker они удаляются одним batch `DEL` до
  чтения. Пока Redis недоступен, чтения идут в PostgreSQL. После восстановления
  Redis устаревшее значение может отдаваться до истечения TTL (300 с) или
  удаления dirty-ключей при первой cache-операции.
- `set_many` при сбое не делает отдельный `DEL` на каждый ключ (это были бы N
  сетевых таймаутов): сначала открывается breaker, затем все ключи пачки
  помечаются dirty.
- Batch-чтение использует pipeline `HMGET`, недостающие ключи добирает одним SQL
  `WHERE (namespace, key) IN (...)`, затем pipeline-заполнение.
- `fresh=1` у GET-эндпоинтов обходит кэш и читает PostgreSQL: этим пользуется
  reconciliation, чтобы не сверяться с устаревшим кэшем.
- GET-чтение идёт cache-aside: сначала `counter-redis`; при промахе или
  недоступном Redis — `counter-db`, затем заполнение кэша. Запись — наоборот:
  сначала транзакция в `counter-db`, после коммита обновление/инвалидация
  `counter-redis`. Это не 2PC и не «резервная копия»: кэш производный.

| Отказ | Поведение |
| --- | --- |
| Redis недоступен | circuit breaker на 5 секунд, чтения идут в PostgreSQL, пишется `counter_cache_failures_total`; недоступность кэша не превращается в 503 |
| PostgreSQL недоступен | чтения обслуживаются из кэша, значения могут быть устаревшими; записи — 503, производитель повторит команду |
| Пул `counter-db` исчерпан | `get_conn()` ждёт свободное соединение до `COUNTER_DB_CHECKOUT_TIMEOUT` (5 с) вне замков, затем 503; это осознанный предел ожидания |
| `counter-db` зависла | `connect_timeout=2` с и `statement_timeout=5000` мс на соединениях пула; HTTP-клиент производителя ограничен `COUNTER_TIMEOUT=2` с и повторит команду |

Метрики: `counter_requests_total{op,status}`, `counter_apply_seconds`,
`counter_cache_hits_total`, `counter_cache_misses_total`,
`counter_cache_failures_total`, `counter_command_duplicates_total`.

## 5. SAGA: оркестрация, outbox, компенсации

### 5.1. Выбранный паттерн

Выбрана **оркестрированная SAGA по REST**: оркестратор — чат-сервис, counter —
пассивный идемпотентный участник. Шаги и компенсации живут в производителе; counter
не знает доменных событий и не подписывается на чужие схемы. В отличие от
хореографии через брокер, здесь порядок шагов и точка отказа видны в одном месте,
а counter не зависит от формата событий чата.

Событие для счётчика фиксируется в transactional outbox Tarantool вместе
с сообщением — одной локальной транзакцией. Отдельный брокер не нужен,
а недоступность counter не блокирует приём сообщений.

### 5.2. Отправка сообщения

1. **T1 — локальная транзакция Tarantool.** `dialog_send` вставляет сообщение и
   строку `counter_outbox` с операциями `+1` для
   `unread:{recipient}:{dialog_id}` и `unread:{recipient}:total`. Обе записи
   фиксируются атомарно; `event_key` (UUID) служит `idempotency_key` команды.
2. **T2 — шаг участника.** Relay читает pending-строки и вызывает
   `POST /v1/counters/apply` с `idempotency_key = event_key`.
3. **T3 — локальная транзакция Tarantool.** Relay помечает строку `sent`.
4. При сбое T2 — retry с экспоненциальным backoff (1, 2, 4, 8, 16, 30 с + jitter);
   counter дедуплицирует по ключу. Сообщение уже видно получателю, поэтому T1 не
   откатывается: модель — at-least-once + сходимость.
5. Crash между T2 и T3 безопасен: после рестарта relay повторит команду, а counter
   вернёт сохранённый ответ, не удвоив значение.
6. Сетевые ошибки/5xx, а также 401/403/429 считаются временными и повторяются с
   backoff; после `COUNTER_RELAY_MAX_ATTEMPTS=20` или прочих 4xx (например,
   409/422) строка переходит в `failed` (DLQ), метрика
   `counter_outbox_failed_total`; разбор — вручную или сверкой.

### 5.3. Отметка прочитанного

1. **T1 — Tarantool.** `dialog_mark_read` обновляет `read_state.last_read_id`,
   считает `k` — сколько сообщений собеседника попало в прочитанный диапазон — и
   вставляет outbox с `-k` для диалога и `-k` для total.
2. **T2.** Relay идемпотентно применяет декременты.
3. Если T2 не прошёл, счётчик остаётся завышенным до повтора — это допустимая
   eventual consistency; UI показывает значение из counter.
4. Повторная отметка того же диапазона даёт `k=0`, outbox не создаётся
   (`marked=0`, `outbox_id=null`) — двойного уменьшения нет.

Декремент при read — это компенсация накопленного `+1` при send. Если сообщение
будет удалено в будущем, компенсацией станет обратная операция `-1`; в текущем ДЗ
удаления сообщений нет, но механика описана и используется в read-сценарии.

### 5.4. Посты: второй производитель

- `POST /post/create`: после коммита поста в Citus — best-effort `+1` в
  `posts:{author}` с ключом `post:{post_id}:create` и коротким таймаутом.
- `PUT /post/delete/{id}`: после удаления — `-1` с ключом `post:{post_id}:delete`.
- Ошибка counter логируется и инкрементит `counter_sync_failed_total`, но не ломает
  создание/удаление поста: источник истины — таблица `posts`, счётчик чинится
  сверкой. Отдельный outbox для постов не строится, чтобы не усложнять стенд;
  чат остаётся эталонным SAGA-путём.

### 5.5. Reconciliation

`scripts/reconcile_counters.py` пересчитывает реальное состояние и сравнивает его с
counter:

- `--namespace unread --user-id N` читает `dialog_unread_all(N)` (список диалогов и
  фактический unread каждого), сравнивает ключи диалогов и `total`; перед сверкой
  по умолчанию ждёт опустошения `counter_outbox` (до 30 с), чтобы не учесть
  increment дважды; с `--fix` outbox перепроверяется перед починкой, при появлении
  pending снимок пересобирается; `--no-wait` — аварийный ручной режим. Проверка
  outbox не замораживает трафик: сверку запускают при низком трафике, иначе
  события, пришедшие после повторной проверки, останутся вне снимка;
- `--namespace posts --user-id N` или `--all` сравнивает с `COUNT(*)` из Citus после
  паузы `--settle-seconds` (по умолчанию 2 с), чтобы не перезаписать значение, пока
  best-effort вызов ещё летит. Для `--all` к SQL-счётчикам добавляются существующие
  `posts:*` из листинга counter (лимит 1000 ключей): авторы без постов получают 0,
  иначе «зависший» счётчик не был бы найден;
- counter читается с `fresh=1` (в обход Redis): сверка не должна доверять кэшу,
  который мог отстать от PostgreSQL;
- `--fix` выставляет ожидаемое значение через `PUT` с `expected_version`. При 409
  версия для повтора берётся из `detail.current` тела ответа; если тела нет — из
  свежего чтения `fresh=1`. Чинятся и значения по диалогам, и total;
- вывод содержит `checked`, `drifted`, `fixed`, `remaining`, `counter_drift`;
  exit code 1, если drift остался после прогона без `--fix`. `counter_drift` остаётся
  в выводе сверки: counter не отдаёт его в Prometheus, потому что не видит источники
  истины.

### 5.6. Гарантия консистентности и почему не 2PC

Гарантия — **eventual consistency** с ограниченным временем сходимости
(retry relay + запуск сверки). Strong consistency не заявляется.

- Инкременты и декременты коммутативны, поэтому порядок доставки не важен; при гонке
  read/send возможен временный отрицательный unread, UI клампит `max(0, value)`.
- 2PC между Tarantool и PostgreSQL не используется: это разные хранилища с разными
  протоколами, распределённая транзакция удерживала бы блокировки на время сетевых
  вызовов, требует координатора и снижает доступность. При недоступном участнике
  она либо блокирует пользовательский запрос, либо всё равно требует retry.
- 2PC не отменяет проблему потерянного ответа: даже при двухфазном коммите
  производителю нужен идемпотентный повтор. Поэтому выбраны local transactions +
  outbox + at-least-once + идемпотентность + сверка — они дают сходимость без
  распределённых блокировок.
- Счётчик — производное значение: для unread источник истины — сообщения и
  `read_state`, для posts — таблица `posts`. Расхождение допустимо, пока оно
  обнаруживается и чинится.

## 6. Условия экспериментов и результаты

Все прогоны — на едином compose-стенде, клиент нагрузки запускался внутри контейнера
`app`. Если не указано иное, работал один экземпляр `counter`, трафик шёл через
Nginx `:8081` (снаружи — `http://localhost:8081`, внутри сети — `http://nginx:8081`).
Профиль — 90% чтений и 10% записей: batch-чтение 10 ключей из 200 засеянных,
`apply` с `delta=+1` и уникальным `idempotency_key`. Клиент повторял неудачные
запросы с экспоненциальным backoff; `errors` — ошибки после повторов.

### 6.1. Базовая нагрузка

Условия: 90 секунд, 16 потоков, кэш включён, один экземпляр `counter`.

| Метрика | Значение |
| --- | --- |
| Всего запросов | 64 091 (57 665 чтений, 6 426 записей) |
| Средний RPS | 712,12 |
| p50 / p95 | 21,28 мс / 31,41 мс |
| errors | **0** |
| cache hits / misses | 576 409 / 291 |
| cache hit ratio | **99,95%** |
| cache failures | 0 |
| `X-Upstream` | один инстанс counter |

При 90% batch-чтений горячие ключи почти всегда попадают в Redis: 576 409 попаданий
и 291 промах дают hit ratio 99,95%. Cache failures — 0, errors — 0.

### 6.2. Chaos 1 — scale counter=3 и kill реплики

Условия: `--scale counter=3`, нагрузка 30 секунд, через ~8 секунд после старта
убита первая реплика `docker kill -s KILL`.

| Метрика | Значение |
| --- | --- |
| Всего запросов | 40 604 за 30 с |
| Средний RPS | 1 353,47 |
| p50 / p95 | 11,09 мс / 21,64 мс |
| errors | **0** |
| Nginx retry | `ust=502, 200` |

Nginx держит `resolver 127.0.0.11` и `server counter:8000 resolve`; после kill
трафик ушёл на живые реплики, retry подтверждён логом `up=..., ... ust=502, 200`.
Был один краткий 502, когда Nginx на несколько секунд счёл все upstream мёртвыми;
клиентский retry его поглотил, итоговые errors — 0. После эксперимента масштаб
возвращён к одной реплике.

### 6.3. Chaos 2 — остановлен counter-redis

Условия: `docker compose stop counter-redis`, 16 потоков, 30 секунд. Чтения уходят
в PostgreSQL через circuit breaker.

| Метрика | После правки |
| --- | --- |
| Всего запросов | 9 920 |
| Средний RPS | 330,67 |
| p50 / p95 | 37,52 мс / 120,66 мс |
| errors | **0** |
| cache failures | +13 |
| Ответы 503 в логах counter | **0** |

До правки на 16 потоках было **2 ошибки из 8 673**: пул `counter-db` на 8 соединений
при исчерпании сразу отдавал `PoolError`, и часть чтений получала 503 «connection
pool exhausted». Прогон выявил дефект; исправление — блокирующий checkout пула
(`COUNTER_DB_CHECKOUT_TIMEOUT=5`): `get_conn()` ждёт свободное соединение вне
замков, после чего отдаёт `CounterDBUnavailable`. Таблица выше — первый прогон
после этого исправления: errors=0 и 0 ответов 503, p95 120,66 мс, потому что
запросы ждут соединение. Повторный прогон после остальных правок (16 потоков, 30 с):
9 756 запросов, errors **0**, avg RPS 325,2, p50/p95 37,73/124,77 мс,
cache failures +17. Redis после эксперимента поднят, healthy.

### 6.4. Chaos 3 — остановлены counter и counter-relay

Условия: `docker compose stop counter counter-relay`, затем 5 сообщений через чат.

- Пока counter лежит, сообщения сохранены в Tarantool (5 штук), `GET unread` и
  `total` отдают `{"unread":5,"source":"actual"}`, `counter_outbox` pending = 5.
- После `docker compose start counter counter-relay` relay доставил 5 событий;
  `unread` и `total` стали `{"unread":5,"source":"counter"}`, outbox pending = 0,
  метрика `counter_outbox_pending` = 0. Сообщения не потеряны, счётчики сошлись.

### 6.5. Chaos 4 — порча счётчика и reconciliation

- У пользователя с фактическим unread = 5 значение `unread:{id}:total` через counter
  API выставлено в **4242**.
- Сверка без `--fix`: `checked=2 drifted=1 fixed=0 remaining=1`, exit 1.
- Сверка `--fix`: `checked=2 drifted=1 fixed=1 remaining=0`, exit 0; значение
  вернулось к **5**.

### 6.6. Посты и регрессия

- Posts: create &rarr; `posts:{author}` +1, delete &rarr; −1; при сбое counter расхождение
  чинится `reconcile_counters.py --namespace posts`.
- `pytest tests/` в `app` — **209 passed, 7 skipped** (7 skipped — DB-тесты
  counter, которым нужен `COUNTER_DB_HOST`); те же 7 тестов в контейнере
  `counter` — **7 passed**.
- `verify_counters.py` — **7/7 PASS**; `verify_chat.py` — **6/6**, `verify_feed.py` —
  **15/15**, `verify_ws.py` — **4/4**.
- `docker compose ps`: app/chat/counter/counter-relay/counter-db/counter-redis,
  оба Tarantool, nginx и остальной стек — Up; ключевые сервисы healthy.

### 6.7. Контрольные проверки после правок

- **Cold-start.** Остановлены `counter`, `counter-relay`, `counter-db` и
  `counter-redis`; `docker compose up -d app chat nginx` поднял социальную часть,
  `:8080` ответил 200, chat healthy, counter не стартовал. После
  `docker compose up -d counter-db counter-redis counter counter-relay` все
  четыре сервиса стали healthy.
- **Fresh-чтение.** После прямой правки `counter-db` (`value=99`, `version=2`)
  обычный GET вернул кэшированное `value=1`, а `?fresh=1` — `value=99`,
  подтверждая обход кэша для сверки.
- **Dirty-ключи.** Unit-тесты: сбой `set_many` на 100 ключах даёт один pipeline и
  ни одного отдельного `DEL` на каждый ключ; после закрытия breaker устаревший ключ
  удаляется batch `DEL` до `HMGET`. На стенде остановка Redis на время чтения не дала
  503/ошибок (chaos 2), записи шли в PostgreSQL.
- **Posts --all.** Счётчик `posts:999999=7` без постов у автора: сверка
  `--namespace posts --all --fix` увидела его (SQL пуст), выставила 0
  (`fixed=5`, `remaining=0`), повторное `fresh=1`-чтение вернуло 0.
- **Сверка unread.** После сценариев verify: `checked=2 drifted=0
  remaining=0 counter_drift=0`.
- **Таймауты `counter-db`.** На соединении пула `SHOW statement_timeout` &rarr; `5s`.

## 7. Ограничения и заметки для production

**Гарантии и ограничения лабораторной реализации**

- **Eventual consistency.** Счётчик может отставать от источника истины на время
  retry relay или до запуска сверки; strong consistency не заявляется. Временный
  отрицательный unread возможен при гонке read/send, UI клампит значение.
- **Relay — один экземпляр.** Несколько relay требуют партиционирования outbox или
  лизов; в текущем стенде это не входит в задачу. После падения relay pending-строки
  остаются в outbox и доставляются после рестарта.
- **Исторические сообщения считаются прочитанными.** При первом обращении
  `read_state` инициализируется максимумом id в диалоге, поэтому старый unread не
  начисляется. Правило относится к стенду; для реального внедрения нужен
  продуктовый выбор «история прочитана/не прочитана».
- **Posts — best-effort.** Между коммитом поста и вызовом counter нет outbox;
  расхождение исправляет сверка.
- **Журнал идемпотентности растёт.** `counter_commands` не чистится: для production
  нужны retention, партиционирование или архивирование по `created_at`.
- **Лабораторные креды и auth.** Статический `X-Service-Token`, креды
  `counter/counter` и открытые `/healthz`/`/metrics` — осознанное упрощение. В
  production нужны секреты, mTLS/network policy, ограничение доступа к метрикам.
- **Redis эфемерный.** `counter-redis` запущен без persistence; данные переживают
  потерю кэша, после рестарта кэш прогревается заново. Кратковременный сбой Redis
  может отдать устаревшее значение до TTL или удаления dirty-ключей; записи при
  этом идут в PostgreSQL, а сверка читает `fresh=1`.
- **Cold-start и изоляция compose.** `nginx`, `chat`, `counter-relay` и Prometheus
  больше не зависят от `counter`: `docker compose up -d app chat nginx` поднимает
  их и при остановленных `counter-db`/`counter-redis`, `:8080` отвечает. Сам
  `counter` ждёт `counter-db` healthy, а `counter-redis` — только
  `service_started`: кэш опционален, сервис стартует и при мёртвом Redis.
- **Outbox растёт.** Строки `counter_outbox` в статусах `sent`/`failed`
  накапливаются; в production нужны retention/архивирование и разбор DLQ.
- **DB-интеграционные тесты counter** (`tests/test_counter_store_db.py`)
  запускаются только в контейнере `counter` (там задан `COUNTER_DB_HOST`);
  локально они пропускаются.
- **Cache-метрики при scale > 1 приблизительны.** `/metrics` через Nginx попадает в
  случайную реплику, у каждой свои счётчики; для baseline и chaos 2 с одной репликой
  цифры точные.
- **Короткий 502 после kill.** Nginx может на несколько секунд счесть все upstream
  мёртвыми, пока DNS/resolver не обновится; клиентский retry скрывает ошибку. Для
  нулевых ошибок без retry нужны более агрессивный health-check/resolve или
  увеличение `proxy_next_upstream_tries`.
- **Пул `counter-db` ждёт до 5 секунд.** При исчерпании пула latency растёт
  (p95 120,66 мс в chaos 2), при длительной перегрузке запрос получит 503 по
  deadline — это осознанный предел ожидания.
- **Postgres-baseline чата не участвует в SAGA.** При `DIALOGS_BACKEND=postgres`
  новые read/unread-эндпоинты отвечают 501; старые send/list работают как раньше.
- **`counter_drift` — результат офлайн-сверки.** Для метрики Prometheus нужен
  отдельный экспорт/Pushgateway.

**Что учесть в production**

- `counter-db` — это PostgreSQL с отдельными backup/HA и мониторингом; в лаборатории
  один экземпляр и volume.
- `counter` stateless и масштабируется за Nginx; при нескольких репликах нужны общие
  метрики (агрегация) и контроль соединений к `counter-db`.
- Relay в production — несколько партиционированных воркеров с лизами/leader
  election; outbox нужно чистить/архивировать.
- Для SAGA нужны трассировка `event_key`/`idempotency_key` и алерты на
  `counter_outbox_pending`, `counter_outbox_failed_total`, `counter_cache_failures_total`,
  `counter_command_duplicates_total`.
- Секреты, mTLS, сетевые политики и ограничение `/metrics` — обязательные шаги перед
  выкладкой за пределы лаборатории.

## 8. Ссылки на код, конфиги и скрипты

| Файл | Что содержит |
| --- | --- |
| `counter/main.py` | FastAPI-приложение, `/v1` API, auth, метрики |
| `counter/store.py` | идемпотентность, транзакции, CAS, cache-aside, batch/листинг |
| `counter/cache.py` | Redis-кэш, versioned-Lua, circuit breaker |
| `counter/db.py` | пул `counter-db`, блокирующий checkout |
| `counter/init.sql` | схема `counters` и `counter_commands` |
| `counter_client.py` | HTTP-клиент производителей |
| `chat/main.py` | read/unread API чата с fallback на фактический подсчёт |
| `chat/store.py` | `read_state`, `counter_outbox`, UDF-вызовы |
| `chat/relay.py` | relay outbox &rarr; counter, backoff, DLQ, метрики `:9101` |
| `tarantool/init.lua` | `dialog_send`, `dialog_mark_read`, `dialog_unread*`, outbox |
| `docker-compose.yml` | `counter-db`, `counter-redis`, `counter`, `counter-relay` |
| `fault-tolerance/nginx/nginx.conf` | listener `:8081`, `counter_backend`, retry |
| `monitoring/prometheus.yml` | job `counter` (DNS SD) и `counter-relay` (`:9101`) |
| `scripts/verify_counters.py` | 7 сквозных сценариев |
| `scripts/counter_load.py` | нагрузка через Nginx, CSV и summary |
| `scripts/reconcile_counters.py` | сверка unread/posts, `--fix`, ожидание outbox |
| `scripts/show_counters.py` | отображение счётчиков пользователя |
| `tests/test_counter_store.py`, `tests/test_counter_app.py`, `tests/test_counter_db.py` | unit-тесты store/API/пула |
| `tests/test_chat_unread.py` | тесты read/unread и outbox |

Команды запуска, примеры API, нагрузка и chaos-сценарии — в README, раздел
«ДЗ „Сервис счётчиков“».
