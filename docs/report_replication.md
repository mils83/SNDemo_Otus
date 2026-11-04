# Отчёт по ДЗ №9 «Репликация»

Тот же скелет социальной сети (FastAPI + PostgreSQL, psycopg2, без ORM), ветка
`dz9-replication`. Цель — настроить кластер «мастер + 2 потоковые реплики»,
перенести чтения на реплики и измерить эффект той же читающей нагрузкой, что и
в базовой линии на одиночном узле.

Окружение: Docker на Windows недоступен, весь Docker-кластер поднят на
удалённом хосте `<REMOTE_HOST>` (операции через `scripts/docker-remote.ps1`
и `ssh`, репозиторий синхронизируется в `/home/<REMOTE_USER>/<REMOTE_DIR>`); приложение uvicorn
работает на Windows и ходит в кластер по сети.

## 1. Настройка репликации

Схема задаётся `docker-compose.replication.yml` (образ `postgres:18`, сеть
compose по умолчанию):

| Сервис | Контейнер | Порты (host:container) | Роль |
|---|---|---|---|
| `db-master` | `social_master` | `5432:5432` | мастер, чтение+запись |
| `db-replica-1` | `social_replica1` | `5433:5432` | потоковая реплика, только чтение |
| `db-replica-2` | `social_replica2` | `5434:5432` | потоковая реплика, только чтение |

Мастер:

- `init.sql` (основная схема ДЗ №1) +
  `replication/master/master-init.sql` — монтируются в
  `/docker-entrypoint-initdb.d/` как `01-init.sql` / `02-init.sql`.
- `master-init.sql` создаёт роль `replicator` (`LOGIN REPLICATION`) и добавляет
  в `pg_hba.conf` строку `host replication replicator 0.0.0.0/0 trust`: при
  `POSTGRES_HOST_AUTH_METHOD=trust` официальная точка входа пишет только
  `host all all all trust`, а ключевое слово `ALL` не совпадает с базой
  `replication`. Скрипты инициализации выполняются до старта сервера, а
  `pg_hba.conf` входит в `pg_basebackup`, поэтому правило есть и на репликах.
- `command: postgres -c 'max_wal_size=2GB' -c 'wal_keep_size=1GB'` —
  `wal_keep_size` добавлен после того, как два одновременных `pg_basebackup`
  привели к удалению ещё нужного WAL-сегмента
  (`requested WAL segment ... has already been removed`).

Реплики (сервисы `db-replica-1` / `db-replica-2`):

- точка входа — `bash /opt/bootstrap.sh` (смонтирован `:ro` из
  `replication/replica/bootstrap.sh`); volume для PGDATA отсутствует.
- `bootstrap.sh` при пустом PGDATA ждёт `pg_isready` мастера, делает
  `pg_basebackup -R -X stream -U replicator -h $MASTER_HOST` и `sed`-ом
  дописывает `application_name` в `primary_conninfo`
  (`postgresql.auto.conf`): `db-replica-1` → `replica_a`,
  `db-replica-2` → `replica_b`.
- Репликация асинхронная, физическая (потоковая). Контроль на мастере:

```
SELECT application_name, state, sync_state FROM pg_stat_replication;
 replica_b|streaming|async
 replica_a|streaming|async
```

- Контроль на репликах: `SELECT pg_is_in_recovery();` → `t` (обе в recovery,
  т. е. принимают только чтение).

## 2. Перенос запросов (роутинг чтение/запись)

В `database.py` заведён второй набор пулов: переменная окружения
`REPLICA_URLS` (список `host:port` через запятую, по умолчанию
`localhost:5433,localhost:5434`) разбирается парсером, и на каждую реплику
создаётся свой `ThreadedConnectionPool` с теми же параметрами, что и пул
мастера (отдельный пул на хост, т. к. у psycopg2-пула фиксированный набор
kwargs). Выдача соединения — `get_db_connection(role="master"|"replica")`:
для роли `replica` пулы выбираются по кругу (`itertools.cycle` по
индексам пулов); если реплик нет или они недоступны — используется пул
мастера. Чтобы помечать выданные соединения, оба пула создаются с
`connection_factory=TaggedConnection` (наследник `psycopg2.extensions.connection`:
у C-объекта базового класса нет `__dict__`, и атрибуты `_pool_role` /
`_owner_pool` на нём ставить нельзя). Возврат — `put_db_connection` смотрит
`_pool_role` и возвращает соединение в пул-владелец. Счётчики выдач по пулам
ведутся в `_POOL_STATS = {"master": ..., "replicas": ...}` и отдаются через
`GET /debug/db-pool-stats`.

В `main.py` на роль `replica` переведены оба читающих обработчика — `get_user`
и `search_users` (`get_db_connection("replica")`); запись осталась на мастере:
`/user/register`, `/login` и добавленный в этой ДЗ `POST /perf/write`
(параметризованный `INSERT INTO write_test ... RETURNING id`) используют пул
мастера по умолчанию. Контракты эндпоинтов и авторизация не менялись.

## 3. Замеры чтения

Методика та же, что в базовой линии (ДЗ №6): `scripts/load_test.py`
со смешанной нагрузкой на чтение `get_user`/`search_users` (mix 0.3), разогрев 5 с,
окно замера 15 с, уровни параллелизма 1/10/100/1000. Изменилась только БД:
вместо одиночного узла — кластер из раздела 1, чтение идёт с реплик.

Подготовка стенда (вывод команд на кластере):

- стартовое состояние до генерации: `SELECT count(*) FROM users` на мастере —
  `1` (остаток дымовых проверок предыдущего шага);
- `venv\Scripts\python.exe scripts\generate_data.py` (TRUNCATE + массовый
  INSERT на мастер, порт 5432):

```
rows=1000000, distinct first_name=106, distinct last_name=104
top first_name: [('Анна', 28823), ('Александр', 25920), ('Мария', 25409), ('Дмитрий', 22784), ('Сергей', 22393)]
top last_name: [('Иванов', 23782), ('Иванова', 23407), ('Петрова', 18571), ('Петров', 18564), ('Смирнова', 18409)]
```

- счётчик после генерации по всем трём узлам: мастер `1000000`,
  `social_replica1` `1000000`, `social_replica2` `1000000` — набор данных
  отреплицировался на обе реплики до начала нагрузки (порог «хотя бы
  ~950 000» перекрыт, лаг на момент проверки нулевой);
- индексы на мастере (`scripts/create_indexes.sql`, попадают на реплики через
  репликацию):

```
CREATE INDEX
ANALYZE
```

### 3.1 Сравнение с базовой линией

Сырые CSV: `docs/reports/replication/readload_before.csv` (одиночный узел) и
`docs/reports/replication/readload_after.csv` (мастер + 2 реплики).

Пропускная способность (RPS):

| c | до | после | Δ |
|---|---|---|---|
| 1 | 163.5 | 187.6 | +14.7 % |
| 10 | 85.2 | 297.8 | ×3.50 (+249.5 %) |
| 100 | 95.0 | 132.4 | +39.4 % |
| 1000 | 74.8 * | 116.0 * | качественно * |

Латентности, мс (до → после):

| c | p50 | p95 | p99 | ошибки |
|---|---|---|---|---|
| 1 | 5.6 → 4.9 | 7.6 → 6.6 | 9.3 → 8.3 | 0 → 0 |
| 10 | 119.6 → 15.5 | 214.0 → 100.2 | 267.8 → 148.2 | 0 → 0 |
| 100 | 904.0 → 543.3 | 2212.8 → 2133.0 | 3727.8 → 3160.0 | 0 → 0 |
| 1000 * | 7430.7 → 5236.0 | 24761.3 → 17275.7 | 28608.6 → 18104.1 | 1 → 0 |

\* Уровень `c=1000` сравнивается только качественно: в базовой линии он шёл
не в своё окно (29.7 с вместо 15 с, RPS 74.8 нормирован на фактическое окно
29.7 c), а в прогоне «после» окно тоже превысило 15 с (19.9 с). Поэтому RPS этого
уровня нельзя сопоставлять как точные числа. Качественно: при `c=1000` на
кластере все латентности ниже, чем на одиночном узле (p50 7430.7 → 5236.0,
p95 24761.3 → 17275.7, p99 28608.6 → 18104.1), ошибок нет (1 → 0), и окно
замера сократилось (29.7 → 19.9 с) — при сопоставимом числе запросов
(2221 → 2304).

Для уровней 1/10/100 (единственное строгое сравнение, см. сноску про
`c=1000`): добавление двух потоковых реплик и перенос чтений на них увеличило
пропускную способность на всех уровнях (×1.15 / ×3.50 / ×1.39) и снизило
латентности; сильнее всего эффект при `c=10` (p50 −87 %, p95 −53 %). Чтение ушло
с мастера: мастер-пул за все прогоны выдал единицы соединений (только
авторизация), реплики обслужили десятки тысяч запросов на чтение (раздел 4).

## 4. Матрица распределения нагрузки

Критерий «нагрузка перешла на слейв»: счётчик выдач соединений из
реплика-пулов (`replicas`) существенно больше счётчика мастер-пула
(`master`) на том же процессе приложения. Значения `GET /debug/db-pool-stats`:

| Момент | master | replicas |
|---|---|---|
| Пул-статы до register/get (прогон роутинга, раздел 2) | 0 | 0 |
| После `POST /user/register` | 1 | 0 |
| После `GET /user/get/1` + `GET /user/search` | 2 | 2 |
| После `POST /perf/write` | 3 | 2 |
| После прогонов нагрузки «после» (4 уровня, этот замер; счётчики после перезапуска бекенда для прогона «после») | 6 | 15731 |

После четырёх уровней нагрузки: `{"master": 6, "replicas": 15731}` —
15737 выдач всего, из них 99.96 % из реплика-пулов. Шесть выдач мастер-пула —
это авторизация тестировщика (`ensure_user` на каждый уровень: первая
попытка логина после TRUNCATE, register нового пользователя, логин после
register — итого 3, плюс по одному логину на уровнях 2–4); все запросы на чтение (`get_user`/`search_users`, включая прогревочные прогоны) прошли
через реплики. Асимметрия счётчиков показывает: читающую нагрузку при прогонах
обслуживали реплики, мастер остался на записях.

## 5. Кворумная репликация

Кворумный (синхронный) режим включается параметром `synchronous_standby_names`
без перезапуска сервера. Артефакт — `replication/enable_quorum.sql`:

```sql
-- ДЗ №9: кворумная синхронная репликация.
-- FIRST 1 (replica_a, replica_b): каждая транзакция ждёт подтверждения ОДНОЙ
-- (самой приоритетной доступной) реплики из списка; список пересортируется по
-- позициям — в отличие от ANY 1, промоушен оставшегося узла гарантированно
-- сохраняет все подтверждённые коммиты (раздел 6).
ALTER SYSTEM SET synchronous_standby_names = 'FIRST 1 (replica_a, replica_b)';
SELECT pg_reload_conf();
```

`synchronous_commit` не менялся (по умолчанию `on`). Применение на мастере
(`cat replication/enable_quorum.sql | docker exec -i social_master psql -U
postgres -d social_network -Atf -`):

```
ALTER SYSTEM
t
```

Проверка настроек после reload:

```
SHOW synchronous_standby_names; → FIRST 1 (replica_a, replica_b)
SHOW synchronous_commit;        → on
```

Состояние реплик (`SELECT application_name, state, sync_state FROM
pg_stat_replication;`):

```
 replica_b|streaming|potential
 replica_a|streaming|sync
```

Ровно одна реплика (`replica_a`) выбрана подтверждающей, вторая —
`potential`. Терминология PostgreSQL 18: метка `sync_state = 'quorum'`
выставляется только в `ANY`-модели; при `FIRST 1` выбранная реплика помечается
как `sync` (второй по приоритету — `potential`). Это штатное состояние
FIRST-модели: транзакции ждут подтверждения одной приоритетной реплики из
списка.

Почему `FIRST 1`, а не `ANY 1`: в `ANY 1` подтверждение может дать любая
реплика из списка, и при потере мастера подтверждённые транзакции могут
оказаться именно на потерянном узле — повышение оставшейся реплики тогда
теряет часть транзакций. `FIRST 1` подтверждает транзакцию самой приоритетной
доступной репликой, поэтому продвижение оставшегося узла гарантированно
сохраняет все подтверждённые транзакции — это детерминированность эксперимента
с потерей транзакций (раздел 6).

Дымовая проверка синхронности записи: `INSERT INTO write_test (payload) VALUES
('quorum-smoke') RETURNING id;` на мастере прошёл сразу, не зависнув в ожидании
подтверждения кворумом, — `2` / `INSERT 0 1` (id = 2; при выполнении команды
через pwsh→ssh→bash потребовалась перестановка кавычек вокруг литерала — текст
SQL не менялся).
Строка видна на реплике: `SELECT count(*) FROM write_test;` на
`social_replica1` — `2` (мастер — тоже `2`). Кластер оставлен работать с
включённым кворумом — это финальное состояние для эксперимента раздела 6.

## 6. Эксперимент с потерей транзакций

Цель: убить мастер сигналом SIGKILL под пишущей нагрузкой, вручную повысить самую
продвинутую реплику, переподключить выжившую реплику свежим basebackup-ом от нового
мастера и проверить, что ни одна транзакция, подтверждённая клиенту кворумом
(HTTP 201), не потерялась. Инструменты: `scripts/write_load.py` (CSV попыток),
`scripts/verify_loss.py` (сверка id по CSV с мастером),
`scripts/promote_replica.ps1` (повышение). Время ниже — локальное +03:00
(в CSV клиента — UTC).

### 6.1 Хронология

| Время (+03) | Событие |
|---|---|
| 10:39:19 | Синхронизация репозитория на хост: `pwsh -File scripts/docker-remote.ps1 -Sync` |
| 10:39:28 | Бекенд запущен (переменные окружения `DB_HOST=<REMOTE_HOST>`, `REPLICA_URLS=<REMOTE_HOST>:5433,<REMOTE_HOST>:5434`); `GET /docs` → `200` |
| 10:39:32.7 | Старт фонового клиента: `write_load.py --concurrency 20 --duration 60 --warmup 3 --out docs\reports\replication\write_fo.csv` (BASE_URL=http://127.0.0.1:8000) |
| 10:39:47.7–10:39:48.1 | **Убийство мастера** (T+15 c от старта клиента, см. 6.2) |
| 10:41:06.5 | Клиент завершился сам: `confirmed = 1517`, `failed = 47`, длительность 88.1 с (17.8 rps) — дольше 60 с: подвисшие записи доезжали клиентским таймаутом 30 c |
| 10:41:10 | `promote_replica.ps1`: LSN равные → ничья → повышение `social_replica1` (см. 6.3): `pg_promote → t`, `pg_is_in_recovery = f` на первом опросе, `wal_keep_size = '1GB'` + `pg_reload_conf → t`; `PROMOTED=social_replica1`, `MASTER_PORT=5433` |
| 10:41:15 | Переподключение реплики: `rm -sf db-replica-2` + `up -d db-replica-2` (оба compose-файла) — контейнер `social_replica2` пересоздан, свежий basebackup от нового мастера |
| 10:41:27 | `social_replica2`: `pg_is_in_recovery = t`; `SELECT count(*), max(id) FROM write_test` → `3448|3448`; `pg_stat_wal_receiver.status` → `streaming`; `primary_conninfo` → `host=db-replica-1` |
| 10:41:47 | Случайно поднятый при пересоздании реплики старый мастер остановлен обратно (`docker compose stop db-master`) — см. 6.5, отступление 1 |
| 10:42:32 | Кворум восстановлен на новом мастере явно (см. 6.5, отступление 2): `pg_stat_replication` → `replica_b|streaming|sync` |
| 10:42:38–10:42:43 | Старый бекенд убит (PID 53124), перезапущен с переменными окружения `DB_PORT=5433`, `REPLICA_URLS=<REMOTE_HOST>:5434`; `GET /debug/db-pool-stats` → `200` `{"master":0,"replicas":0}` |
| 10:42:47 | Финальный `verify_loss.py --dbport 5433`: `confirmed_in_csv = 1517`, `db_count = 3448`, `missing = 0`, `lost = 0` |

Базовое состояние на момент старта эксперимента: кворум `FIRST 1` включён
(`replica_a|streaming|sync`, `replica_b|streaming|potential`), `write_test` —
1576 строк, `max(id) = 1576`.

### 6.2 Убийство мастера

Через 15.0 c после старта клиента (10:39:47.7), во время фазы замера:

```
$ ssh <REMOTE_USER>@<REMOTE_HOST> "docker compose -f /home/<REMOTE_USER>/<REMOTE_DIR>/docker-compose.replication.yml kill -s KILL db-master"
 Container social_master Killing
 Container social_master Killed
```
(выполнено 10:39:47.715 → 10:39:48.052).

Последствия видны по CSV клиента: последний `201` — `2026-11-04T07:39:47.852+00:00`
(ответ пришёл в окне убийства: SIGKILL доезжал до контейнера в интервале
.715–.052), первый отказ — `07:39:47.850+00:00`. Дальше все записи падали до
конца фазы замера: последний отказ `07:40:34.193+00:00`. Разбор 47 отказов:
`500` — 21 (бекенд сразу получил ошибку соединения с мёртвым мастером),
`ReadTimeout` — 26 (записи, зависшие на фиксации в момент убийства мастера, клиент отсыпался
по таймауту 30 c). Бекенд после убийства мастера остался смотреть на мёртвый порт 5432 —
в его логе серия `POST /perf/write HTTP/1.1" 500 Internal Server Error`.

### 6.3 Повышение реплики (`scripts/promote_replica.ps1`)

Скрипт сравнивает `pg_last_wal_replay_lsn()` обеих реплик численно
(`X/Y` → `X*2^32 + Y`, шестнадцатеричное), при ничьей продвигает `social_replica1`, ждёт
`pg_is_in_recovery() = f` (цикл 1 c, таймаут 30 c) и на новом мастере ставит
`wal_keep_size = '1GB'` (`ALTER SYSTEM` + `pg_reload_conf`, SQL подаётся через
stdin в `docker exec -i` — вложенные кавычки pwsh→ssh→bash непроверяемы).
Вывод запуска от 10:41:10 дословно:

```
social_replica1: pg_last_wal_replay_lsn = 0/1A430A80
social_replica2: pg_last_wal_replay_lsn = 0/1A430A80
promotion target: social_replica1 (0/1A430A80 vs 0/1A430A80)
pg_promote -> t
[10:41:10] pg_is_in_recovery = f
ALTER SYSTEM
 pg_reload_conf
----------------
 t
(1 row)

PROMOTED=social_replica1
MASTER_PORT=5433
```

LSN совпали (`0/1A430A80`) — сработало детерминированное разрешение ничьей:
`social_replica1`. `pg_is_in_recovery() = f` пришло на первом же опросе цикла
(повышение завершилось быстрее 1 c). Повышенный узел **не пересоздавался** —
никаких `up`/`restart` для него после убийства; контейнер жил непрерывно
(`Up 32 minutes` на фоне переподнятой реплики `Up 32 seconds`).

### 6.4 Переподключение реплики и кворум

`social_replica2` пересоздан с полным удалением (`rm -sf`) — PGDATA жил в слое
контейнера, поэтому новый контейнер стартовал с пустой базой и инициализировался
`pg_basebackup` от нового мастера (`MASTER_HOST: db-replica-1` из
`docker-compose.failover.yml`). Проверка через 12 c:

```
$ docker exec social_replica2 psql -U postgres -d social_network -Atc 'SELECT pg_is_in_recovery(); SELECT count(*), max(id) FROM write_test; SELECT status FROM pg_stat_wal_receiver;'
t
3448|3448
streaming
```

`postgresql.auto.conf` пересозданной реплики: `primary_conninfo = 'host=db-replica-1
user=replicator application_name=replica_b password=replicator'` и
унаследованный от нового мастера (basebackup уже после `ALTER SYSTEM`)
`wal_keep_size = '1GB'`.

`pg_stat_replication` на новом мастере (`social_replica1`) после переподключения:

```
replica_b|streaming|async|00:00:00.012839|00:00:00.013125
```

Выжившая реплика `streaming`, но `sync_state = async`. Повторное чтение позже —
`replica_b|streaming|async||` (поля лагов то заполнены, то NULL — фиксируется
как есть). Причина — отступление 2 из 6.5: настройки `ALTER SYSTEM` мастера не
переносятся потоковой репликацией, и кворум на повышенном узле не включался
сам. После явного восстановления кворума (10:42:32):

```
ALTER SYSTEM SET synchronous_standby_names = 'FIRST 1 (replica_a, replica_b)';
SELECT pg_reload_conf();
```
```
replica_b|streaming|sync||
```

Итоговое состояние кластера: мастер — `social_replica1:5433` (таймлайн после
повышения), синхронная реплика — `social_replica2:5434` (`replica_b`, `sync`),
старый мастер `social_master:5432` остановлен (`Exited (0)`).

### 6.5 Отступления от буквы протокола (все задокументированы)

1. **Случайный подъём старого мастера.** `docker compose up -d db-replica-2`
   за собой по `depends_on` поднял убитый `db-master` (10:41:15): контейнер
   пережил `kill` и стартовал как *независимый* мастер на 5432 (таймлайн 1).
   Зафиксировано его состояние до остановки (10:41:41): `Up 26 seconds`,
   `pg_is_in_recovery() = f`, `write_test` → `3448|3448`, `pg_stat_replication`
   → 0 строк (никто не реплицируется с него). Данных он не потерял и новых
   записей не принял (клиент к тому моменту завершился, бекенд писал только
   500/таймауты). Чтобы устранить расщепление (два независимых мастера), остановлен обратно:
   `docker compose -f docker-compose.replication.yml stop db-master`
   (10:41:47, `Exited (0)`). Повышенный узел при этом не затрагивался.
2. **Кворум не унаследовался — восстановлен явно.** Бриф ожидал, что
   повышенный узел наследует `synchronous_standby_names`. Факт: на
   `social_replica1` `SHOW synchronous_standby_names` → пусто. Разбор: настройка
   жила в `postgresql.auto.conf` **мастера** (`synchronous_standby_names =
   'FIRST 1 (replica_a, replica_b)'`, `ALTER SYSTEM` из раздела 5), а `ALTER SYSTEM`
   не переносится потоковой репликацией; basebackup реплик сделан до этого
   `ALTER SYSTEM`, поэтому в их PGDATA настройки нет. На `postgresql.conf`
   мастера параметр закомментирован. Конфигурационное решение (10:42:32):
   `ALTER SYSTEM SET synchronous_standby_names = 'FIRST 1 (replica_a, replica_b)';
   SELECT pg_reload_conf();` на новом мастере → реплика стала `sync` (выше).
   До восстановления кворума (окно 10:41:10–10:42:32) запись на нового мастера
   шла бы в асинхронном режиме — в это окно пишущей нагрузки не было
   (клиент уже завершился в 10:41:06).

### 6.6 Итог: verify_loss

```
$ python scripts/verify_loss.py --csv docs/reports/replication/write_fo.csv --dbport 5433
confirmed_in_csv = 1517
db_count = 3448
missing = 0
lost = 0
```

Отклонение: плановый `verified_after_fo.csv` не создаётся (CLI пишет
консольный вывод) — артефакт: `verified_after_fo.txt`.

Критерий выполнен: `lost = 0` и `confirmed_in_csv = 1517 > 0`. Числа согласуются
независимо: 1564 строки CSV = 1517 × `201` + 47 отказов; `db_count = 3448` =
1576 (до эксперимента) + 355 (прогревочные записи клиента, в CSV намеренно не
попадают) + 1517 (подтверждённые); `max(id)` на новом мастере = `max(id)` в CSV
= 3448, `count = max(id)` — в последовательности id нет дыр.

Вывод: каждая транзакция, подтверждённая клиенту кворумом (HTTP 201), включая
запись, подтверждённую в момент убийства мастера (`07:39:47.852+00:00`), присутствует на
повышенном узле — синхронный кворум подтвердил транзакцию до смерти мастера, и
ручное повышение самой продвинутой реплики его сохранило. «Потерянными» оказалась
только не подтверждённая клиенту часть (47 не-201 попыток: 21 × `500` +
26 × `ReadTimeout`) — это ожидаемое поведение, а не потеря подтверждённых
транзакций. Протокол воспроизводится с нуля по приложениям A и B ниже.

## 7. Соответствие критериям ДЗ

1. **«В отчёте корректно описано, как настроена репликация»** — раздел 1:
   схема `docker-compose.replication.yml` (мастер `social_master` + 2
   потоковые реплики, инициализация `pg_basebackup -R`, `application_name`
   `replica_a`/`replica_b`, `pg_hba` для роли `replicator`), контрольный факт
   `pg_stat_replication` — обе реплики `streaming`. Кворумная модель
   (`FIRST 1`, `sync_state = sync`/`potential`) — раздел 5.
2. **«2 запроса переведено на чтение со слейва»** — раздел 2: `get_user`
   (`/user/get/{id}`) и `search_users` (`/user/search`) берут соединение
   ролью `replica` (`main.py`); пулы реплик с круговой выдачей и
   `TaggedConnection` — `database.py`.
3. **«Нагрузочное тестирование показало, что нагрузка перешла на слейв»** —
   таблица сравнения раздела 3.1 (CSV `readload_before.csv` /
   `readload_after.csv`) и счётчики пулов раздела 4:
   `{"master": 6, "replicas": 15731}` — 15737 выдач, из них 99.96 % из
   реплика-пулов; мастер остался на записях.
4. **«Проведён эксперимент по потере и непотере транзакций»** — раздел 6:
   убийство мастера под нагрузкой на запись (6.2), ручное повышение `social_replica1`
   (6.3), хронология 6.1; подтверждено кворумом `confirmed = 1517`, не
   подтверждено `failed = 47` (21 × `500` + 26 × `ReadTimeout`), потеряно
   `lost = 0` (`verify_loss`, 6.6); кворум восстановлен на новом мастере явно
   (6.5, отступление 2).

## Приложение A. Протокол воспроизведения «с нуля»

Команды — как фактически выполнялись в этой ДЗ (Docker-демон — удалённый хост
`<REMOTE_HOST>`, репозиторий синхронизирован в `/home/<REMOTE_USER>/<REMOTE_DIR>`, приложение —
локально на Windows; при локальном Docker ssh-команды заменяются локальными
`cat ... | docker exec -i ...`).

1. **Базовая линия (до) — одиночный узел.** Поднять базовый
   `docker-compose.yml` (контейнер `social_db`, порт 5432: локально —
   `docker-compose up -d`, на удалённом хосте —
   `pwsh -File scripts/docker-remote.ps1 -Compose docker-compose.yml -Command "up -d"`),
   сгенерировать данные и накатить индексы:

    ```powershell
    $env:DB_HOST='<REMOTE_HOST>'
    venv\Scripts\python.exe scripts\generate_data.py
    ssh <REMOTE_USER>@<REMOTE_HOST> "cd /home/<REMOTE_USER>/<REMOTE_DIR> && cat scripts/create_indexes.sql | docker exec -i social_db psql -U postgres -d social_network -Atf -"
    ```

2. **Бекенд одиночного режима** (только `DB_HOST`, без `REPLICA_URLS`) и
   замер чтения «до» (mix 0.3, окно 15 с, уровни 1/10/100/1000):

    ```powershell
    venv\Scripts\python.exe scripts\load_test.py --all --duration 15 --warmup 5 --mix 0.3 --phase before --tag repl --out docs\reports\replication\readload_before.csv
    ```

3. **Кластер** — `docker-compose.replication.yml` (см. README: «Поднятие
   кластера», варианты А/Б).

4. **Данные и индексы на мастер кластера** (на реплики доедут репликацией;
   контроль: `SELECT count(*) FROM users` = `1000000` на всех трёх узлах):

    ```powershell
    $env:DB_HOST='<REMOTE_HOST>'
    venv\Scripts\python.exe scripts\generate_data.py
    ssh <REMOTE_USER>@<REMOTE_HOST> "cd /home/<REMOTE_USER>/<REMOTE_DIR> && cat scripts/create_indexes.sql | docker exec -i social_master psql -U postgres -d social_network -Atf -"
    ```

5. **Кворум `FIRST 1`** на мастере:

    ```powershell
    ssh <REMOTE_USER>@<REMOTE_HOST> "cd /home/<REMOTE_USER>/<REMOTE_DIR> && cat replication/enable_quorum.sql | docker exec -i social_master psql -U postgres -d social_network -Atf -"
    ```

   Проверка: `sync_state` подтверждающей реплики — `sync`, второй —
   `potential` (раздел 5).

6. **Бекенд режима кластера** (см. README: «Запуск бекенда») и замер чтения
   «после» — та же команда с `--phase after` и
   `--out ...\readload_after.csv`:

    ```powershell
    venv\Scripts\python.exe scripts\load_test.py --all --duration 15 --warmup 5 --mix 0.3 --phase after --tag repl --out docs\reports\replication\readload_after.csv
    ```

7. **Эксперимент с потерями транзакций** (убийство мастера под нагрузкой на запись,
   повышение реплики, переподключение реплики, `verify_loss`) — полный протокол
   из десяти шагов в приложении B.

## Приложение B. Протокол эксперимента с потерями транзакций

Кластер: мастер `social_master:5432`, реплики `social_replica1:5433`
(`replica_a`) и `social_replica2:5434` (`replica_b`), синхронный кворум
`FIRST 1` включён (`ALTER SYSTEM` на мастере, см. раздел 5). Docker — на
удалённом хосте `<REMOTE_HOST>`, приложение — локально. Фактические результаты
прогона 2026-11-04 — раздел 6.

1. Синхронизация исходников на Docker-хост:

    ```powershell
    pwsh -File scripts/docker-remote.ps1 -Sync
    ```

2. Бекенд против исходного мастера (порт 8000; в отдельном окне/фоне):

    ```powershell
    $env:DB_HOST='<REMOTE_HOST>'; $env:REPLICA_URLS='<REMOTE_HOST>:5433,<REMOTE_HOST>:5434'
    venv\Scripts\python.exe main.py
    ```

   Проверка: `GET http://127.0.0.1:8000/docs` → 200.

3. Фоновый клиент записи (строка в CSV на каждую попытку фазы замера,
   непустой `id` = подтверждённая кворумом запись, HTTP 201):

    ```powershell
    $env:BASE_URL='http://127.0.0.1:8000'
    venv\Scripts\python.exe scripts\write_load.py --concurrency 20 --duration 60 --warmup 3 --out docs\reports\replication\write_fo.csv
    ```

4. Через ~15 c после старта клиента — убийство мастера (аналог kill -9):

    ```powershell
    ssh <REMOTE_USER>@<REMOTE_HOST> "docker compose -f /home/<REMOTE_USER>/<REMOTE_DIR>/docker-compose.replication.yml kill -s KILL db-master"
    ```

5. Дождаться самостоятельного завершения клиента (подвисшие записи
   доезжают клиентским таймаутом 30 c — запуск может длиться дольше 60 c).

6. Ручное повышение самой продвинутой реплики:

    ```powershell
    pwsh -File scripts\promote_replica.ps1
    ```

   Скрипт сравнивает `pg_last_wal_replay_lsn()` реплик (ничья →
   `social_replica1`), делает `pg_promote(wait_seconds := 60)`, ждёт
   `pg_is_in_recovery() = f`, ставит на новом мастере
   `wal_keep_size = '1GB'` и печатает `PROMOTED=<container>` /
   `MASTER_PORT=<5433|5434>`. Повышенный узел **не пересоздавать** — его
   PGDATA в слое контейнера, `up`/`restart` означает потерю всех данных.

7. Переподключение выжившей реплики (контейнер пересоздаётся, свежий
   basebackup от нового мастера — `MASTER_HOST: db-replica-1` из
   `docker-compose.failover.yml`; здесь повышение получило `social_replica1`):

    ```powershell
    ssh <REMOTE_USER>@<REMOTE_HOST> "cd /home/<REMOTE_USER>/<REMOTE_DIR> && docker compose -f docker-compose.replication.yml -f docker-compose.failover.yml rm -sf db-replica-2 && docker compose -f docker-compose.replication.yml -f docker-compose.failover.yml up -d db-replica-2"
    ```

   Внимание: `depends_on` может поднять убитый старый мастер — остановите
   его обратно (`docker compose -f docker-compose.replication.yml stop
   db-master`), чтобы не осталось двух независимых мастеров. Готовность
   реплики: `SELECT pg_is_in_recovery();` → `t`, `pg_stat_wal_receiver.status`
   → `streaming`.

8. Кворум на новом мастере **не наследуется** (настройка жила в
   `postgresql.auto.conf` старого мастера и не переносится потоковой репликацией
   вместе с basebackup, сделанным раньше) — включается явно:

    ```sql
    ALTER SYSTEM SET synchronous_standby_names = 'FIRST 1 (replica_a, replica_b)';
    SELECT pg_reload_conf();
    ```

   Проверка: `SELECT application_name, state, sync_state FROM pg_stat_replication;`
   на новом мастере → выжившая реплика `streaming` / `sync`.

9. Перезапуск бекенда на новую топологию (мастер 5433, реплика 5434):

    ```powershell
    $env:DB_HOST='<REMOTE_HOST>'; $env:DB_PORT='5433'; $env:REPLICA_URLS='<REMOTE_HOST>:5434'
    venv\Scripts\python.exe main.py
    ```

   Проверка: `GET http://127.0.0.1:8000/debug/db-pool-stats` → 200.

10. Проверка потерь (id подтверждённых записей из CSV против нового мастера):

    ```powershell
    venv\Scripts\python.exe scripts\verify_loss.py --csv docs\reports\replication\write_fo.csv --dbport 5433
    ```

    Критерий успеха: `lost = 0` при `confirmed_in_csv > 0`. Результат прогона
    2026-11-04: `confirmed_in_csv = 1517`, `db_count = 3448`, `missing = 0`,
    `lost = 0` — все подтверждённые кворумом транзакции пережили аварийное переключение
    (подробности — раздел 6).

Примечание: команда переподключения реплики `rm -sf db-replica-2` из
протокола привязана к конкретному повышению (в этом прогоне повышалась
`social_replica1`, выживала вторая реплика `social_replica2`). Переподключайте
ВТОРУЮ реплику, НИКОГДА не повышенный узел — его PGDATA в слое контейнера,
пересоздание означает потерю всех данных нового мастера.
