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
- Стек единый и уже на Citus; переключение бэкенда диалогов — переменная окружения
  `DIALOGS_BACKEND` при перезапуске `app`. Replication-стек запускается без `app` и
  не затрагивается.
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
| `scripts/migrate_dialogs.py` | перенос истории из Citus в Tarantool батчами |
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
| `dialog_has` | `id` | `{exists=bool}` (read-only, проверка миграции) |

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

Стек уже единый и работает на Citus (см.
`docs/superpowers/specs/2026-12-07-citus-single-stack-design.md`): координатор,
воркеры, Redis, RabbitMQ, API, воркер ленты, WebSocket и мониторинг. Диалоги и раньше
жили на координаторе в распределённой `messages`, поэтому SQL-бэкенд baseline — это
существующая Citus-реализация; отдельная таблица и схема для неё не нужны.

- В канонический `docker-compose.yml` добавляется сервис `tarantool` (образ Tarantool
  3.x, порт 3301, монтирование `tarantool/init.lua`, volume `tarantool_data`,
  healthcheck через `socket.tcp_connect`).
- `app` получает `TARANTOOL_HOST=tarantool`, `TARANTOOL_PORT=3301`, креды и
  `DIALOGS_BACKEND: ${DIALOGS_BACKEND:-tarantool}`. Подстановка из окружения
  позволяет переключить бэкенд без правки файла:
  `DIALOGS_BACKEND=postgres docker compose up -d app`.
- `postgres` — прежний SQL-путь к распределённой `messages` (single-shard запросы);
  `tarantool` — новый. Оба работают на одном стенде, с одними пользователями и API.
- `docker-compose.citus.yml` — совместимая заглушка (`include`); отдельных
  citus/replication compose с `app` нет, поэтому дополнительных env там не требуется.
- `requirements.txt`: + `tarantool` (Python-коннектор, точная версия фиксируется при
  реализации).

### 5. Замеры

Общая методика: один хост, один образ приложения, данные создаются тем же API; между
прогонами стек перезапускается, чтобы исключить влияние предыдущего.

1. **Основной сценарий** — `scripts/dialog_load.py --seconds 120 --pairs 4` без
   изменений. Бэкенд переключается переменной окружения и перезапуском только `app`:
   - baseline: `DIALOGS_BACKEND=postgres docker compose up -d app`, затем
     `docker compose exec app python scripts/dialog_load.py ... --out scripts/data/load_pg.csv`;
   - новый: `docker compose up -d app` (по умолчанию `tarantool`), затем тот же скрипт
     с `--out scripts/data/load_tt.csv`.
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
  проверяют SQL-путь, поэтому запускаются при `DIALOGS_BACKEND=postgres`:
  `DIALOGS_BACKEND=postgres docker compose up -d app && docker compose exec app
  python -m pytest tests/ -v`. Для Tarantool-бэкенда основной интеграционный тест —
  `verify_dialogs.py`.

### 7. Перенос данных

`scripts/migrate_dialogs.py`: читает распределённую `messages` с координатора Citus
батчами (например, по 1000 по возрастанию `id`), вызывает `dialog_import`, после
каждого батча сверяет накопленное число с `dialog_count` (read-only UDF), в конце
выборочно проверяет содержимое через `dialog_list`. Источник — та же история, которую
видел SQL-бэкенд; отдельной «plain» таблицы нет. `dialog_import` идемпотентен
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

1. Tarantool: `init.lua`, TAP-тесты, сервис в единый compose, healthcheck.
2. `dialog_store.py`, перевод эндпоинтов, флаг backend, метрики.
3. Переключатель `DIALOGS_BACKEND` через env compose; baseline — существующая
   Citus-реализация, отдельных схем не добавляем.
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
3. Миграция — из распределённой `messages` координатора Citus (та же история, что у
   SQL-бэкенда). Миграция не участвует в замере.
4. Проверка WAL — двухфазный скрипт (`seed` / `check`) с перезапуском контейнера
   оператором.
5. Отдельной «plain» таблицы нет: baseline — существующая Citus-реализация, поэтому
   `init.sql` и Citus-схема не меняются.
6. Для проверки переноса добавлен read-only UDF `dialog_count`; импорт идемпотентен.
7. `DIALOGS_BACKEND` — переменная окружения compose (`${DIALOGS_BACKEND:-tarantool}`);
   переключение на baseline — `DIALOGS_BACKEND=postgres docker compose up -d app`.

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
