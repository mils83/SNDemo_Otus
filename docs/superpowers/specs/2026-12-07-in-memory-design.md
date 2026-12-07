# Дизайн: ДЗ «Применение In-Memory СУБД» (Tarantool + UDF)

## Намерение и зачем

Выполнить домашнее задание курса «Высоконагруженные системы» (In-Memory вычисления) на
базе текущего проекта: модуль личных диалогов сейчас хранит сообщения в SQL (Citus),
а логика — в Python-обработчиках. Нужно перенести хранение в In-Memory СУБД с
application server и перенести логику в UDF, затем сравнить производительность под
нагрузкой «до» и «после». Форма сдачи — исходники в репозитории и docker-compose с
локальным запуском; отчёт описывает замеры.

Модуль — диалоги (`POST /dialog/{user_id}/send`, `GET /dialog/{user_id}/list`):
у него уже есть генератор нагрузки, понятный контракт и известный результат прошлого
ДЗ (Citus: ~167 RPS в среднем, p95 до 64.5 мс при 4 парах, 120 с).

## Цели / не-цели / анти-цели

**Цели**

1. Tarantool 3.x как хранилище сообщений диалогов (space `messages`, memtx) и application
   server: Lua-процедуры `dialog_send`, `dialog_list`, `dialog_import`.
2. Python вызывает только UDF через коннектор (`conn.call(...)`), прямых запросов в
   space'ы нет.
3. REST-контракты диалогов не меняются; данные пользователей остаются в PostgreSQL
   (проверка существования получателя — до вызова UDF).
4. Переключатель `DIALOGS_BACKEND=postgres|tarantool` позволяет мерить «до» и «после» на
   одном стенде одной сборкой; по умолчанию — `tarantool`.
5. Скрипт переноса существующих сообщений из PostgreSQL в Tarantool с проверкой числа
   строк.
6. Замеры: штатный `dialog_load.py` (4 пары, 120 с, send+list) на обоих бэкендах и
   дополнительный чистый read-замер на диалоге фиксированного размера (1000 сообщений,
   только `list`).
7. Наблюдаемость: гистограмма и счётчики времени ответа диалогов с меткой backend,
   панель в Grafana, графики «до/после» в отчёте.
8. Проверки: Lua-тесты UDF, `verify_dialogs.py` через API, юнит-тесты Python-слоя.
9. Отчёт `docs/reports/report_in_memory.md` и раздел README с локальным запуском.

**Не-цели**

- Кластер Tarantool, шардирование, репликация и отказоустойчивость: стенд — один узел;
  процесс масштабирования описывается в отчёте текстом.
- Перенос пользователей/друзей/ленты в Tarantool.
- Изменение контрактов и кодов ответов существующих REST-методов.
- Замена Citus-стенда: прошлое ДЗ остаётся воспроизводимым.

**Анти-цели (провал)**

- Python ходит в Tarantool прямыми select/insert вместо вызова UDF.
- Логика диалога остаётся в Python (ключ пары, проверка «не себе», выборка — в коде
  приложения).
- «До» и «после» меряются на разных данных или разных методиках, либо выигрыш получен
  отключением durability без оговорки.
- В репозиторий попадают внутренние адреса/креды рабочего окружения.

## Ограничения

- Практические прогоны — на DockerHost по SSH (`.superpowers/remote-env.md`, не
  коммитится); README/отчёт/скрипты — только `localhost`.
- Перед коммитом — проверка staged-файлов по `.superpowers/hygiene-pattern.txt`.
- Существующие контракты `/dialog/*` не меняются: `send` → `{"message": "..."}` (200),
  400 — самому себе, 404 — получатель не найден; `list` → массив
  `{"from": str, "to": str, "text": str}` хронологически.
- Остальные стеки не ломаются: в citus- и replication-compose у `app` явно
  `DIALOGS_BACKEND=postgres`, основной compose — `tarantool`.
- Стиль проекта: синхронный код, русские комментарии, параметризованные SQL-запросы.
- Лабораторные креды Tarantool (`dialog/dialog`) и Postgres (`postgres/postgres`) —
  осознанное упрощение стенда.

## Рассмотренные подходы

**Где хранить диалоги.**

1. **Tarantool, memtx + WAL (выбран).** Данные в памяти, запись в WAL переживает
   рестарт — сравнение с PostgreSQL честное по durability. UDF — родная возможность
   application server.
2. Tarantool с `wal_mode=none` — максимальная скорость, но сравнение с PostgreSQL
   некорректно: у одного журнал есть, у другого нет. Оставляем как справочную точку
   в отчёте, не как основной замер.
3. Redis + Lua — инфраструктура уже есть, но диапазонное чтение диалога и серверная
   логика беднее; Redis ближе к кэшу, чем к «In-Memory СУБД с application server».

**Как общается приложение.** Только коннектор `tarantool` и вызовы Lua-процедур
(`call`) — требование ДЗ. Вариант «драйвер + прямые операции со space'ами» отвергнут.

**Как сравнивать.** Переключатель `DIALOGS_BACKEND` на одном стенде (выбран): одинаковая
сборка, машина, данные и скрипт. Вариант «до» из прошлого Citus-отчёта отвергнут:
другая конфигурация и другой день.

**Read-замер.** Штатный send+list даёт растущий диалог, и `list` тянет всю историю —
цифры зависят от объёма. Для честного сравнения чтения добавлен отдельный замер:
диалог фиксированного размера (1000 сообщений), только `list`, оба бэкенда.

## Проработанное «как»

### 1. Компоненты

| Компонент | Что делает |
| --- | --- |
| `tarantool` (новый сервис compose) | memtx-хранилище сообщений, WAL, UDF |
| `tarantool/init.lua` | `box.cfg`, space/index/sequence, функции, права |
| `dialog_store.py` (новый модуль) | выбор backend, вызов UDF или SQL, маппинг ошибок |
| `main.py` | эндпоинты диалогов делегируют в `dialog_store`, метрики |
| `scripts/dialog_plain_schema.sql` | таблица `messages` для PG-бэкенда (baseline) |
| `scripts/migrate_dialogs.py` | перенос истории PG → Tarantool батчами |
| `scripts/dialog_read_bench.py` | read-замер на фиксированном диалоге |
| `scripts/plot_in_memory.py` | графики «до/после» из CSV/JSON |

### 2. Tarantool: схема и UDF

```lua
box.cfg{ listen = 3301, wal_mode = 'write' }

box.schema.space.create('messages', { if_not_exists = true, engine = 'memtx' })
box.space.messages:format({
    { name = 'id',           type = 'unsigned' },
    { name = 'dialog_id',    type = 'string'   },
    { name = 'sender_id',    type = 'unsigned' },
    { name = 'recipient_id', type = 'unsigned' },
    { name = 'text',         type = 'string'   },
    { name = 'created_at',   type = 'number'   },  -- unix time
})
box.space.messages:create_index('primary', { parts = { { 1, 'unsigned' } } })
box.space.messages:create_index('dialog', {
    parts = { { 2, 'string' }, { 1, 'unsigned' } }, unique = false,
})
box.schema.sequence.create('message_id', { if_not_exists = true })
```

UDF (имена без точек, регистрируются в `_G` и через `box.schema.func`):

| Функция | Вход | Выход |
| --- | --- | --- |
| `dialog_send` | `sender, recipient, text` | `{ok=true, id}` или `{ok=false, error='self'}` |
| `dialog_list` | `a, b` | массив `{from, to, text}` (строки, хронологически) |
| `dialog_import` | массив `{id, sender, recipient, text, created_at}` | `{ok=true, imported=n}` |
| `dialog_count` | — | `{count=n}` (read-only, для миграции и health) |

Правила внутри UDF: канонический `dialog_id = min(a,b)..':'..max(a,b)`; `sender ==
recipient` — ошибка `self`; пустой текст разрешён (текущий контракт API его принимает,
менять поведение нельзя); `id` выдаёт sequence; `list` читает вторичный индекс
`dialog` (упорядочен по `id`); `import` делает upsert по `id` (`space:replace`),
сохраняет исходные id и `created_at` и поднимает sequence до максимума, поэтому
частично прерванный перенос можно повторить.

Права: пользователь `dialog/dialog`, ему `read/write/execute` на space и функции;
`guest` отключён. Для лаборатории креды задаются в compose.

### 3. Python-слой и API

- `dialog_store.py`:
  - `send(sender_id, recipient_id, text)` → `(ok, error)`; для `tarantool` —
    `conn.call('dialog_send', (sender, recipient, text))`, результат разбирается;
    для `postgres` — прежний INSERT.
  - `list_messages(a, b)` → список API-словарей; для `tarantool` —
    `conn.call('dialog_list', (a, b))`, для `postgres` — прежний SELECT.
  - соединение с Tarantool — **на поток** (`threading.local`, как pika-канал в API):
    обработчики FastAPI синхронные и живут в threadpool, общий коннектор
    не потокобезопасен и сериализовал бы запросы. Ленивое создание, таймауты,
    переподключение при ошибке; число соединений ограничено размером threadpool.
  - проверка «не себе» — в UDF (`error='self'` → 400). Если Tarantool недоступен,
    любой запрос диалога отвечает 503: подсистема хранения недоступна, тихого
    отката на PostgreSQL нет. `404` на несуществующего получателя по-прежнему
    определяется SQL-запросом к `users` до вызова UDF.
- Пустой текст не отклоняется: контракт API этого не запрещал, UDF его принимает.
- `main.py`: `dialog_send`/`dialog_list` вызывают `dialog_store`, сохраняют коды
  400/404/503 и формат ответа. Проверка «получатель существует» остаётся SQL-запросом
  к `users` до вызова UDF (пользователи не переносятся).
- Метрики: `dialog_request_seconds{op=send|list, backend}` (гистограмма) и
  `dialog_requests_total{op, backend, status}`; backend берётся из окружения.

### 4. Docker Compose и baseline

- Основной `docker-compose.yml`: сервис `tarantool` (образ Tarantool 3.x, порт 3301,
  монтирование `tarantool/init.lua`, volume `tarantool_data`, healthcheck через
  `socket.tcp_connect`), `app` получает `DIALOGS_BACKEND=tarantool`,
  `TARANTOOL_HOST=tarantool`, `TARANTOOL_PORT=3301`, креды.
- PG-бэкенд для baseline: `scripts/dialog_plain_schema.sql` монтируется в основной
  compose вторым init-скриптом Postgres (как отдельный файл, а не правка общего
  `init.sql`): схема `messages` идентична Citus-варианту (`PRIMARY KEY (dialog_id, id)`),
  чтобы случайное переиспользование в Citus не ломало `create_distributed_table`.
  Для существующих volume применяется вручную.
- В Citus-compose у `app` явно `DIALOGS_BACKEND=postgres`, чтобы прошлое ДЗ
  воспроизводилось без Tarantool. В replication-стеке `app` нет (приложение
  запускается локально); для таких запусков README указывает
  `DIALOGS_BACKEND=postgres`.
- `requirements.txt`: + `tarantool` (Python-коннектор, точная версия фиксируется при
  реализации).

### 5. Замеры

Общая методика: один хост, один образ приложения, данные создаются тем же API; между
прогонами стек перезапускается, чтобы исключить влияние предыдущего.

1. **Основной сценарий** — `scripts/dialog_load.py --seconds 120 --pairs 4` без
   изменений:
   - `DIALOGS_BACKEND=postgres` → `scripts/data/load_pg.csv`;
   - `DIALOGS_BACKEND=tarantool` → `scripts/data/load_tt.csv`.
   Сравниваем средний/пиковый RPS, p50/p95, ошибки. Ограничение методики фиксируем:
   `list` возвращает весь диалог, объём растёт, поэтому RPS со временем падает у обоих.
2. **Read-замер** — `scripts/dialog_read_bench.py --messages 1000 --seconds 30
   --threads 4`: одна пара, 1000 сообщений через API, затем только `list`; для каждого
   бэкенда — `scripts/data/read_pg.json` и `read_tt.json`. Даёт сравнение чтения при
   одинаковом объёме.
3. Справочно (не основной результат) — прогон Tarantool с `wal_mode=none` и пометкой
   в отчёте, почему это не сравнение на равных.

### 6. Проверки

- `tarantool/dialog_test.lua` (TAP): `dialog_send` возвращает id, `dialog_list` отдаёт
  хронологический порядок в обе стороны, self/empty ошибки, `dialog_import` и сдвиг
  sequence, симметрия `dialog_id`.
- `scripts/verify_dialogs.py`: через API — send/list, оба направления в одном списке,
  пустой диалог `[]`, 400 на себя, 404 на несуществующего. Проверка WAL двухфазная:
  `--phase seed` создаёт пользователей и сообщения и пишет состояние в
  `scripts/data/verify_dialogs.json`; оператор перезапускает контейнер
  (`docker compose restart tarantool`), затем `--phase check` логинится теми же
  пользователями и сверяет сообщения. Изнутри контейнера `app` Docker недоступен,
  поэтому перезапуск — шаг оператора, а не скрипта.
- Юнит-тесты Python: выбор backend, маппинг результата UDF/ошибок в API-ответы.
- Существующие тесты (`tests/test_dialog_id.py`, `test_dialog_api.py`, `test_sharding.py`)
  остаются зелёными на Citus-стенде с `DIALOGS_BACKEND=postgres`.

### 7. Перенос данных

`scripts/migrate_dialogs.py`: читает `messages` из PostgreSQL батчами (например, по
1000), вызывает `dialog_import`, после каждого батча сверяет накопленное число с
`dialog_count` (read-only UDF), в конце выборочно проверяет содержимое через
`dialog_list`. Источник — обычная таблица `messages` основного compose (PG-baseline);
Citus-источник не обязателен и в стенд не входит. `dialog_import` идемпотентен
(upsert по id), поэтому повторный запуск безопасен. На пустой базе скрипт пишет
«нечего переносить» и завершается с кодом 0. Миграция — отдельная демонстрация, а не
часть замера: оба бэкенда в бенчмарке создают данные одним и тем же API-сценарием.

### 8. Наблюдаемость и отчёт

- Grafana: дашборд `in-memory` (или панели в существующем): RPS и p95 диалогов по
  backend, ошибки; скриншоты во время обоих прогонов.
- `scripts/plot_in_memory.py`: графики RPS/p95 по времени для PG и Tarantool и
  столбики read-замера.
- Отчёт `docs/reports/report_in_memory.md`: схема и UDF, таблица сравнения, графики,
  скриншоты, методика и ограничения (один узел, full-dialog list, WAL), перенос данных.
- README: раздел ДЗ с запуском, переключением backend, командами замеров и ссылкой на
  отчёт.

### 9. Порядок реализации

1. Tarantool: `init.lua`, TAP-тесты, сервис в compose, healthcheck.
2. `dialog_store.py`, перевод эндпоинтов, флаг backend, метрики.
3. PG-baseline: таблица `messages` в `init.sql` + `dialog_plain_schema.sql`.
4. `verify_dialogs.py`, юнит-тесты Python.
5. `migrate_dialogs.py`.
6. `dialog_read_bench.py`, `plot_in_memory.py`, графики.
7. Compose/README/дашборд; прогоны на DockerHost: baseline, Tarantool, read-замер,
   скриншоты.
8. Отчёт, гигиена, коммиты в `hw-in-memory`.

## Уточнения после проверки дизайна

1. Пустой текст остаётся допустимым (контракт не меняется); UDF проверяет только
   `self`. `400` на себя формируется по ответу UDF; при недоступном Tarantool любой
   запрос диалога — `503` (подсистема недоступна целиком).
2. Соединение с Tarantool — на поток (`threading.local`), иначе threadpool FastAPI
   сериализует запросы и замер меряет мьютекс клиента, а не СУБД.
3. Миграция — только из обычной таблицы `messages` основного compose; Citus-источник
   вне стенда. Миграция не участвует в замере.
4. Проверка WAL — двухфазный скрипт (`seed` / `check`) с перезапуском контейнера
   оператором.
5. Таблица baseline не добавляется в общий `init.sql`: отдельный init-скрипт в основном
   compose, схема совместима с Citus.
6. Для проверки переноса добавлен read-only UDF `dialog_count`; импорт идемпотентен.
7. `DIALOGS_BACKEND=postgres` явно задаётся только в Citus-compose; для локальных
   запусков из README — переменной окружения (в replication-compose сервиса `app` нет).

## Что отдано строителю

- Точный тег образа Tarantool и версия Python-коннектора.
- Формат healthcheck и параметры `box.cfg` (`memtx_memory`, `wal_mode`).
- Детали батчей импорта и проверки sequence.
- Точные имена метрик/панелей и структура графиков.
- Формат JSON read-замера.

## Сдача

- Ветка `hw-in-memory`, исходники и compose в репозитории.
- Локальный запуск: `docker compose up -d --build` → API `http://localhost:8000`,
  Tarantool `localhost:3301`, Grafana/Prometheus по профилю `monitoring`.
- Отчёт — `docs/reports/report_in_memory.md`; инструкция — README.
