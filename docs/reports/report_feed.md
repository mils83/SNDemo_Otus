# Отчёт по ДЗ «Лента постов от друзей»

Скелет социальной сети (FastAPI + PostgreSQL, без ORM), ветка `dev`.
Кэш ленты — Redis, формирование ленты на уровне кэша (fan-out on write).

## 1. Архитектура

Весь стек поднимается одной командой:

```bash
docker compose up -d --build
```

| Сервис | Образ | Порт | Назначение |
|---|---|---|---|
| db | postgres:18 | 5432 | источник правды: анкеты, друзья, посты |
| redis | redis:7-alpine | 6379 | ленты и тела постов |
| app | python:3.12-slim (Dockerfile) | 8000 | FastAPI-монолит |

Служебные скрипты запускаются внутри контейнера приложения (все зависимости
уже в образе, `scripts/` смонтирован volume'ом):

```bash
docker compose exec app python scripts/<script>.py
```

## 2. Схема БД

```sql
CREATE TABLE IF NOT EXISTS friends (
    user_id   INTEGER NOT NULL REFERENCES users(id),
    friend_id INTEGER NOT NULL REFERENCES users(id),
    PRIMARY KEY (user_id, friend_id),
    CHECK (user_id <> friend_id)
);

CREATE TABLE IF NOT EXISTS posts (
    id             UUID PRIMARY KEY,
    author_user_id INTEGER NOT NULL REFERENCES users(id),
    text           TEXT NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    seq            BIGSERIAL
);
CREATE INDEX IF NOT EXISTS idx_posts_author_seq ON posts (author_user_id, seq DESC);
```

- Дружба симметричная, хранится **двумя строками** (A→B и B→A): «мои друзья»
  и fan-out — один проход по первичному ключу.
- `posts.id` — UUID (строковый id по спецификации Otus); `seq` — монотонный
  порядок для сортировки ленты (score в Redis).
- Индекс `(author_user_id, seq DESC)` обслуживает перестройку ленты и
  backfill последних 1000 постов автора.

## 3. Структура кэша

| Ключ | Тип | Содержимое |
|---|---|---|
| `feed:{user_id}` | ZSET | member = post_id, score = seq; обрезка до **1000** последних постов друзей |
| `post:{id}` | STRING | JSON `{id, text, author_user_id}`, без TTL (инвалидация явная) |

Чтение ленты `GET /post/feed?offset&limit` — один Lua-вызов в Redis
(EXISTS + ZREVRANGE + MGET тел, 1 round-trip), без обращения к БД.
Промах ключа ленты → ленивая перестройка из БД; промах тела поста → точечный
добор из БД; член ленты без поста в БД → ZREM.

**Fan-out только в «тёплые» ключи.** ZADD/backfill выполняется атомарно с
проверкой EXISTS (Lua). Если ключа ленты нет (кэш холодный/сброшен), лента
не создаётся частичной записью — она целиком перестроится из БД при следующем
чтении. Иначе частичная лента выглядела бы полной и ленивая перестройка
больше не сработала бы.

## 4. Инвалидация кэша (критерий зачёта)

Порядок: сначала коммит в БД, затем кэш.

| Событие | БД | `post:{id}` | `feed:{u}` |
|---|---|---|---|
| create поста | INSERT | SET | ZADD в ленту каждого друга + обрезка до 1000 (только тёплые ключи) |
| update поста | UPDATE | SET (перезапись) | не трогается (id и score те же) |
| delete поста | DELETE | DEL | ZREM из ленты каждого друга |
| friend/add | INSERT 2 строк | — | последние 1000 постов нового друга в мою ленту, симметрично (только тёплые ключи) |
| friend/delete | DELETE 2 строк | — | ZREM последних 1000 постов бывшего друга из обеих лент |
| промах `feed:{u}` | — | — | ленивая перестройка из БД |
| промах `post:{id}` | SELECT | SET | — |

## 5. Перестройка кэшей из СУБД

Два механизма:

1. **Ленивая** — при промахе ключа ленты чтение само перестраивает её
   запросом `posts JOIN friends ... ORDER BY seq DESC LIMIT 1000`.
2. **Явная** — скрипт:

```bash
docker compose exec app python scripts/rebuild_feeds.py            # все ленты
docker compose exec app python scripts/rebuild_feeds.py --user-id 42
```

Демонстрация: `FLUSHDB` в Redis → `GET /post/feed` возвращает ту же ленту
(ленивая перестройка), тела постов снова в кэше; после `rebuild_feeds.py`
`ZCARD feed:{id}` равен числу постов друзей (≤1000).

Redis запускается **без persistence** (`--save "" --appendonly no`): кэш
эфемерный по построению. Рестарт Redis даёт холодный кэш, и ленты
перестраиваются из БД лениво — поэтому устаревшие «тёплые» ключи после
простоя (когда fan-out не мог писать) не возвращаются. `rebuild_feeds.py`
перед работой проверяет `PING` и завершается с кодом 1, если Redis недоступен
(без ложного «перестроено»).

### Миграция существующей БД

`init.sql` выполняется PostgreSQL только при инициализации свежего volume.
Для базы от предыдущих ДЗ есть идемпотентный `scripts/feed_schema.sql`:

```bash
docker compose exec -T db psql -U postgres -d social_network < scripts/feed_schema.sql
```

## 6. Тестовые данные

```bash
docker compose exec app python scripts/generate_data.py     # 1 000 000 анкет
docker compose exec app python scripts/generate_posts.py --users 1000 --friends 10
```

Тексты постов — `posts.txt` из OtusTeam/highload (скачивается при первом
запуске в `scripts/data/`, в репозиторий не коммитится).

| Показатель | Значение |
|---|---|
| Анкет | 1 000 000 |
| Задействовано в лентах | 1000 |
| Дружбы | 5971 связь (11 942 строки) |
| Посты | 8392 (все непустые строки posts.txt) |
| Перестроено лент | 1000 |

## 7. Верификация

`scripts/verify_feed.py` — 13 сквозных сценариев (регистрация, друзья, CRUD
постов, лента, инвалидация, холодный ключ, перестройка, лимит 1000,
альтернативные формы UUID, граница 1000 в SQL-fallback, удаление и unfriend
на полной ленте). Скрипт делает `FLUSHDB` — предназначен только для
тестового контура:

```bash
docker compose exec app python scripts/verify_feed.py
```

```
PASS scenario_friends
PASS scenario_posts_crud
PASS scenario_old_token
PASS scenario_feed_basic
PASS scenario_feed_invalidation
PASS scenario_cold_key
PASS scenario_lazy_rebuild
PASS scenario_rebuild_script
PASS scenario_feed_cap
PASS scenario_uuid_forms
PASS scenario_sql_cap
PASS scenario_delete_full_feed
PASS scenario_unfriend_full_feed
итого: 13/13 PASS
```

Ключевые проверки: новые посты друга видны в ленте сразу; update меняет текст
в ленте; delete и unfriend убирают посты; после FLUSHDB лента перестраивается
целиком (не частичным fan-out); при 1050 постах друга в ленте ровно 1000
самых свежих, `offset=1000` → пустой ответ; альтернативные записи UUID
(uppercase, без дефисов) нормализуются и инвалидация работает по каноническому
ключу; SQL-fallback соблюдает ту же границу 1000; после delete/unfriend на
полной ленте в неё поднимается следующий по друзьям из БД.

## 8. Деградация при недоступном Redis

Все Redis-операции best-effort. При остановленном Redis:

- запись поста/друга проходит (200), кэш-операции логируются и не роняют запрос;
- лента отдаётся SQL-fallback'ом (`posts JOIN friends`), проверено отдельным
  сценарием: пост создан, `GET /post/feed` → 200 с корректными данными;
- после возврата Redis кэш холодный (без persistence), ленты перестраиваются
  лениво из БД — проверен полный цикл: прогрев → stop redis → create/update
  во время простоя → start redis → лента содержит новый пост и новый текст.

## 9. Замер: кэш vs SQL

`scripts/measure_feed.py --requests 200`: свой пользователь, 20 друзей с
постами, страница `limit=10`. Основное сравнение — in-process (одинаковые
условия, без HTTP); полный HTTP-путь приведён для контекста.

```bash
docker compose exec app python scripts/measure_feed.py --requests 200
```

| Путь | avg, мс | p50, мс | p95, мс |
|---|---:|---:|---:|
| HTTP GET /post/feed (контекст) | 1,18 | 1,13 | 1,61 |
| Кэш `get_feed` (in-process) | 0,14 | 0,12 | 0,20 |
| SQL `sql_feed` (in-process) | 0,25 | 0,23 | 0,37 |

Ускорение кэша над SQL по avg: **1,8x**. На малом датасете (8392 поста,
индекс под запрос) SQL тоже субмиллисекундный; выигрыш кэша растёт с объёмом
данных и нагрузкой, так как чтение ленты не зависит от числа друзей и постов
(ZREVRANGE + MGET фиксированной страницы против JOIN каждый раз).

## 10. Известные ограничения

- **Окна рассогласования синхронного fan-out без очереди:** сбой кэша после
  коммита в БД; гонка «перестройка ленты прочитала БД до коммита нового поста,
  а fan-out пропустил холодный ключ». Лечится ленивой перестройкой при
  следующем промахе или скриптом `rebuild_feeds.py`.
- **Микро-неупорядоченность seq:** sequence выдаётся до коммита, при
  конкурентных вставках порядок соседних постов может отличаться от порядка
  коммитов. Для ленты допустимо.
- Лента — последние 1000 постов друзей; offset за пределами кэша возвращает
  пустой ответ без добора из SQL.

## 11. API

| Метод | Описание |
|---|---|
| `PUT /friend/add/{user_id}` (алиас `/friend/set/{user_id}`) | добавить друга (симметрично) |
| `PUT /friend/delete/{user_id}` | удалить друга |
| `POST /post/create` | создать пост, ответ — JSON-строка id |
| `PUT /post/update` | изменить свой пост |
| `PUT /post/delete/{id}` | удалить свой пост |
| `GET /post/get/{id}` | пост (сначала кэш тела) |
| `GET /post/feed?offset=0&limit=10` | лента постов друзей из кэша |

Авторизация — Bearer JWT (`/login`); id пользователя — claim `uid` в токене
(для старых токенов — fallback username→id).