# Отчёт по ДЗ «Масштабируемая подсистема диалогов»

Подсистема личных сообщений на шардированном кластере Citus: запись и чтение
диалога — single-shard запросы, кластер расширяется третьим воркером, а
решардинг выполняется под непрерывной нагрузкой без ошибок и без остановки
приложения. Мониторинг — Prometheus + Grafana, проверка — pytest.

## 1. Архитектура стенда

Стенд вынесен в отдельный `docker-compose.citus.yml`, основной (ванильный)
compose не меняется.

```bash
docker compose -f docker-compose.citus.yml up -d --build
```

| Сервис | Образ | Порт | Назначение |
|---|---|---|---|
| coordinator | citusdata/citus:14.2.0-pg17 | 5432 | координатор: метаданные Citus, локальные `users`/`friends`/`posts`, роутинг запросов |
| worker1, worker2 | citusdata/citus:14.2.0-pg17 | — | воркеры: шарды `messages` |
| worker3 | citusdata/citus:14.2.0-pg17 | — | третий воркер, профиль `scale` — добавляется для демонстрации решардинга |
| redis | redis:7-alpine | 6379 | кэш ленты (существующая функциональность) |
| app | Dockerfile (python:3.12-slim) | 8000 | FastAPI-монолит; один пул соединений к координатору |
| exporter-* | postgres-exporter:v0.17.1 | — | метрики каждого узла, профиль `monitoring` |
| prometheus | prom/prometheus | 9090 | сбор метрик, профиль `monitoring` |
| grafana | grafana/grafana | 3000 | дашборд `Citus cluster`, профиль `monitoring` |

Особенности стенда:

- у всех узлов БД включён `wal_level=logical` — без него rebalancer не может
  переносить шарды онлайн;
- у `app` пустой `REPLICA_URLS`: читающих реплик в этом стенде нет, весь трафик
  идёт в координатор;
- `scripts/` и `tests/` смонтированы в контейнер `app`, поэтому служебные
  скрипты и тесты запускаются внутри него;
- `postgres/postgres`, `trust`-аутентификация и `admin/admin` у Grafana —
  осознанные лабораторные упрощения (см. раздел 10).

## 2. Схема и ключ шардирования

```sql
CREATE TABLE IF NOT EXISTS messages (
    dialog_id    TEXT        NOT NULL,
    id           BIGSERIAL,
    sender_id    INTEGER     NOT NULL,
    recipient_id INTEGER     NOT NULL,
    text         TEXT        NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (dialog_id, id)
);

SET citus.shard_count = 8;
SELECT create_distributed_table('messages', 'dialog_id');
```

Ключ распределения — `dialog_id`, каноническая запись пары пользователей:

```python
dialog_id(a, b) = f"{min(a, b)}:{max(a, b)}"
```

Три свойства, ради которых выбран именно такой ключ:

1. **Симметрия.** `dialog_id(A, B) == dialog_id(B, A)`, поэтому сообщения обоих
   направлений лежат в одном шарде и читаются одним запросом.
2. **Single-shard маршрутизация.** И `INSERT`, и `SELECT ... WHERE dialog_id = ?`
   содержат ключ распределения целиком — координатор отправляет запрос ровно
   одному воркеру, без scatter-gather.
3. **«Эффект Леди Гаги».** Если бы ключом был `sender_id`, все сообщения
   сверхактивного пользователя легли бы в один шард и перегрели его. С ключом
   `dialog_id` записи одного отправителя расходятся по числу его диалогов,
   то есть по всем шардам (раздел 7).

`PRIMARY KEY (dialog_id, id)` включает ключ распределения — требование Citus к
уникальным ограничениям распределённых таблиц. `BIGSERIAL` даёт монотонный
порядок внутри диалога (`ORDER BY id` — хронология). Внешнего ключа на `users`
нет: Citus не поддерживает FK из распределённой таблицы в локальную, поэтому
существование получателя проверяется в обработчике запроса.

8 шардов выбраны вместо дефолтных 32 намеренно: на двух воркерах это 4+4, при
добавлении третьего — 3/3/2, что наглядно показывает работу rebalancer'а.

## 3. API

| Метод | Контракт |
|---|---|
| `POST /dialog/{user_id}/send`, body `{"text": "..."}` | 200 — сообщение записано; 400 — попытка отправить самому себе; 404 — получатель не существует; 401 — нет токена |
| `GET /dialog/{user_id}/list` | 200 — массив `{"from": str, "to": str, "text": str}` в хронологическом порядке; пустой диалог — `[]`; 404 — собеседник не существует |

Отправитель — текущий пользователь из JWT. Оба обработчика вычисляют
`dialog_id` и работают с ним как с обычным параметром запроса:

```sql
INSERT INTO messages (dialog_id, sender_id, recipient_id, text) VALUES (%s, %s, %s, %s);
SELECT sender_id, recipient_id, text FROM messages WHERE dialog_id = %s ORDER BY id;
```

## 4. Single-shard маршрутизация (EXPLAIN)

Запросы к диалогу `1:2` выполняются на одном воркере:

```
Custom Scan (Citus Adaptive)
  Task Count: 1
  Tasks Shown: All
  ->  Task
        Node: host=worker1 port=5432 dbname=social_network
        ->  Index Scan using messages_pkey_102014 on messages_102014 messages
              Index Cond: (dialog_id = '1:2'::text)

Custom Scan (Citus Adaptive)
  Task Count: 1
  ->  Task
        Node: host=worker1 port=5432 dbname=social_network
        ->  Insert on messages_102014
```

`Task Count: 1` и конкретный шард `messages_102014` в плане — чтение и запись
идут в один шард, без обхода всех воркеров.

## 5. Размещение шардов до и после решардинга

Снимки сделаны `scripts/cluster_stats.py` непосредственно перед нагрузкой и
после завершения ребаланса.

| Воркер | Шардов до | Байт до | Шардов после | Байт после |
|---|---:|---:|---:|---:|
| worker1 | 4 | 1 351 680 | 3 | 1 048 576 |
| worker2 | 4 | 720 896 | 3 | 270 336 |
| worker3 | — | — | 2 | 1 622 016 |

Два шарда переехали с worker1/worker2 на новый worker3; размещение выровнялось
по числу шардов (3/3/2, перекос не больше одного шарда). Байты при этом
различаются: шарды не равны по объёму, а rebalancer выравнивает количество
шардов, а не байты. Это ожидаемо для демонстрационного стенда и не влияет на
корректность маршрутизации.

![Шарды и размер по воркерам до/после](img/shards_before_after.png)

## 6. Решардинг без даунтайма под нагрузкой

### Что делает rebalancer

`citus_rebalance_start()` запускает фоновую задачу переноса шардов на узлы, где
их меньше. Перенос выполняется **онлайн**: Citus создаёт на целевом воркере
логическую репликацию шарда (в метриках видна подписка
`citus_shard_move_subscription`), копирует существующие данные, догоняет
изменения, затем атомарно переключает метаданные размещения. Координатор
начинает маршрутизировать запросы к шарду на новый воркер. Приложение при этом
не останавливается: записи продолжают идти, на финальном переключении возможна
короткая пауза на конкретном шарде, но не отказ запроса.

Именно поэтому всем узлам нужен `wal_level=logical`: без логической
репликации перенос потребовал бы остановки записи.

### Сценарий демонстрации

`scripts/reshard_demo.py` делает всё в одном прогоне:

1. снимок кластера `before`;
2. регистрирует `worker3`, если его ещё нет в `pg_dist_node`;
3. запускает непрерывную нагрузку send/list в отдельном потоке;
4. вызывает `citus_rebalance_start()` и ждёт терминального состояния фоновой
   задачи в `pg_dist_background_job` (не по исчезновению progress-функции —
   задача стартует асинхронно);
5. снимок `after`, остановку нагрузки и ассерты.

### Фактический прогон

Нагрузка: 4 пары пользователей, 120 секунд, непрерывные send + list.

| Показатель | Значение |
|---|---:|
| Всего send | 9 885 |
| Всего list | 9 882 |
| Ошибок send / list | 0 / 0 |
| Средний RPS (send+list) | 164,7 |
| Пиковый RPS | 320 |
| Максимальный p95 | 61,3 мс |
| Строк сообщений до / после | 12 221 / 22 110 |
| `max(id)` до / после | 12 265 / 22 154 |

Окно ребаланса: вызов `citus_rebalance_start()` в 18:26:53.885, подтверждение
завершения в 18:27:01.896 (≈8,0 с с учётом постановки задачи в очередь);
фактическое выполнение фоновой задачи — 18:26:58.574 → 18:27:00.821
(**2,25 с**).

Ассерты прогона:

```
PASS: zero_errors_under_load
PASS: no_data_loss
PASS: shards_on_all_active_workers
PASS: balanced_placement
PASS: sequence_continues
placement: {'worker1': 4, 'worker2': 4} -> {'worker1': 3, 'worker2': 3, 'worker3': 2}
```

- **zero_errors_under_load** — за всё окно нагрузки ни одного отказа send/list;
- **no_data_loss** — `count(messages)` после ≥ до + отправлено;
- **shards_on_all_active_workers** — шарды есть на всех трёх активных воркерах;
- **balanced_placement** — перекос размещения ≤ 1 шарда;
- **sequence_continues** — `max(id)` растёт и после переноса, `BIGSERIAL` не
  сломался при смене воркера.

![Таймлайн нагрузки: RPS и p95, окно ребаланса заштриховано](img/load_timeline.png)

На графике видно, что во время переноса шардов (оранжевая область) RPS не
падает до нуля и ошибок нет: пики p95 приходятся на моменты переключения
размещения, после чего латентность возвращается к обычному уровню.

## 7. «Эффект Леди Гаги»

Один «горячий» пользователь отправил по сообщению 20 разным получателям.
Благодаря ключу `dialog_id` эти 20 записей легли в 8 разных шардов, а не в
один:

| shardid | 102008 | 102009 | 102010 | 102011 | 102012 | 102013 | 102014 | 102015 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| сообщений | 3 | 1 | 2 | 2 | 4 | 3 | 2 | 3 |

Все 8 шардов задействованы; максимум на шард — 4 сообщения из 20. Если бы
ключом был `sender_id`, все 20 записей попали бы в один шард и создали горячую
точку. Проверка автоматизирована в `test_lady_gaga_spreads_over_shards`.

![Распределение сообщений горячего пользователя по шардам](img/lady_gaga.png)

## 8. Мониторинг

Профиль `monitoring` поднимает postgres_exporter на каждый узел, Prometheus и
Grafana с провижиненным дашбордом `Citus cluster` (uid `citus-cluster`).

```bash
docker compose -f docker-compose.citus.yml --profile scale --profile monitoring up -d
```

Панели дашборда:

| Панель | Метрика |
|---|---|
| TPS по узлам (commit/s) | `sum by (node) (rate(pg_stat_database_xact_commit{datname="social_network"}[1m]))` |
| Соединения по узлам | `sum by (node) (pg_stat_activity_count{datname="social_network"})` |
| Размер БД `social_network` по узлам | `pg_database_size_bytes{datname="social_network"}` |
| Лаг репликации при переносе шардов | `pg_stat_replication_pg_wal_lsn_diff` |

Последняя панель показывает отставание подписки переноса в байтах: на
скриншоте момента решардинга видна подписка `citus_shard_move_subscription` на
worker3 и рост его метрик — это и есть online-перенос шарда.

![Grafana в момент решардинга](img/grafana_during_reshard.jpeg)

Скриншот снят через SSH-туннель к стенду; на нём только `localhost`, внутренние
адреса в артефакты не попадают.

## 9. Тесты

Набор — 10 pytest-тестов, запускается внутри контейнера `app` (там смонтированы
`tests/`, а `python -m pytest` добавляет `/app` в `sys.path`, поэтому работает
`from dialogs import ...`):

```bash
docker compose -f docker-compose.citus.yml exec app python -m pytest tests/ -v
```

| Файл | Что проверяет |
|---|---|
| `tests/test_dialog_id.py` | симметрия и формат `dialog_id`, различие пар |
| `tests/test_dialog_api.py` | send/list в обе стороны, пустой диалог, изоляция диалогов, краевые случаи (self-send 400, неизвестный 404, без токена 401, мусор в БД не появляется) |
| `tests/test_sharding.py` | 8 шардов, размещение по всем активным воркерам с перекосом ≤ 1, single-shard EXPLAIN (`Task Count: 1`), «Леди Гага» |

Результат на трёх воркерах после решардинга:

```
tests/test_dialog_api.py::test_send_list_both_directions PASSED
tests/test_dialog_api.py::test_empty_dialog PASSED
tests/test_dialog_api.py::test_list_isolation PASSED
tests/test_dialog_api.py::test_send_edge_cases PASSED
tests/test_dialog_id.py::test_dialog_id_symmetry PASSED
tests/test_dialog_id.py::test_dialog_id_format PASSED
tests/test_dialog_id.py::test_dialog_id_distinct_pairs PASSED
tests/test_sharding.py::test_shards_spread_over_workers PASSED
tests/test_sharding.py::test_single_shard_routing PASSED
tests/test_sharding.py::test_lady_gaga_spreads_over_shards PASSED
10 passed
```

## 10. Запуск и воспроизведение (localhost)

### Стенд

```bash
# координатор + 2 воркера + redis + app
docker compose -f docker-compose.citus.yml up -d --build

# полный стенд: третий воркер и мониторинг
docker compose -f docker-compose.citus.yml --profile scale --profile monitoring up -d --build
```

Свежий volume инициализируется автоматически: `init.sql` (пользователи,
друзья, посты) и `scripts/dialog_schema.sql` (расширение Citus, регистрация
воркеров, распределённая `messages`). Для уже существующего volume схема
применяется вручную — скрипт идемпотентен:

```bash
docker compose -f docker-compose.citus.yml exec -T coordinator \
  psql -U postgres -d social_network < scripts/dialog_schema.sql
```

### Тесты

```bash
docker compose -f docker-compose.citus.yml exec app python -m pytest tests/ -v
```

### Нагрузка, снимки и графики

```bash
# нагрузка: CSV с RPS/латентностью/ошибками по секундам
docker compose -f docker-compose.citus.yml exec app \
  python scripts/dialog_load.py --seconds 120 --pairs 4 --out scripts/data/load.csv

# снимки кластера
docker compose -f docker-compose.citus.yml exec app \
  python scripts/cluster_stats.py --label before --out scripts/data/stats_before.json

# графики (scripts/ смонтирован, PNG появятся в scripts/data/img/)
docker compose -f docker-compose.citus.yml exec app \
  python scripts/plot_report.py --load scripts/data/load.csv \
  --before scripts/data/stats_before.json --after scripts/data/stats_after.json \
  --outdir scripts/data/img/
```

### Решардинг под нагрузкой

```bash
docker compose -f docker-compose.citus.yml exec app \
  python scripts/reshard_demo.py --seconds 120 --out scripts/data/reshard_summary.json
```

Скрипт сам добавит `worker3` (он должен быть поднят профилем `scale`),
запустит нагрузку, выполнит ребаланс, сохранит summary и завершится с кодом 1,
если хотя бы одна проверка не прошла.

### Мониторинг

Prometheus — `http://localhost:9090`, Grafana — `http://localhost:3000`
(лабораторный вход `admin/admin`), дашборд `Citus cluster`.

## 11. Ограничения и лабораторные оговорки

- **Один координатор.** Координатор — точка отказа и единый роутер; в
  production-схеме нужен HA-координатор (Patroni/etcd) либо несколько
  координаторов за балансировщиком. В ДЗ это не требовалось.
- **`trust` и простые пароли.** `POSTGRES_HOST_AUTH_METHOD: trust`,
  `postgres/postgres`, `admin/admin` у Grafana — только для лабораторного
  стенда. В реальном окружении — SCRAM, отдельный `pg_hba`, секреты.
- **Нет FK на `users`.** Ограничение Citus (распределённая → локальная
  таблица); существование получателя проверяется приложением. При прямой
  записи в БД в обход API целостность не гарантируется.
- **Ключ — текстовая каноническая пара.** Все писатели обязаны использовать
  `dialogs.dialog_id()`; запись с неканоническим ключом (`2:1` вместо `1:2`)
  создаст «второй» диалог в другом шарде.
- **`list` без пагинации.** По спеке Otus возвращается весь диалог; для очень
  длинных переписок нужна пагинация по `id`.
- **Фиксированные 8 шардов.** Менять число шардов «на лету» нельзя — это
  отдельная операция пересоздания распределённой таблицы; 8 выбраны для
  наглядности демонстрации.
- **Балансировка по числу шардов, не по байтам.** После решардинга 3/3/2, но
  объёмы шардов различаются (см. раздел 5). Для равномерности по диску нужна
  стратегия rebalancer'а по размеру и более равномерные данные.
- **Окно ребаланса в summary** — от вызова `citus_rebalance_start()` до
  подтверждения завершения фоновой задачи; фактическое время переноса видно в
  `pg_dist_background_job` (в прогоне — 2,25 с).

## 12. Файлы ДЗ

| Файл | Назначение |
|---|---|
| `docker-compose.citus.yml` | стенд Citus, профили `scale` и `monitoring` |
| `scripts/dialog_schema.sql` | идемпотентная схема `messages` + регистрация воркеров |
| `dialogs.py` | `dialog_id(a, b)` — ключ шардирования |
| `main.py` | endpoints `send`/`list` |
| `tests/` | pytest-набор (10 тестов) |
| `scripts/dialog_load.py` | генератор нагрузки с CSV-метриками |
| `scripts/cluster_stats.py` | снимки кластера в JSON |
| `scripts/reshard_demo.py` | решардинг под нагрузкой + ассерты |
| `scripts/plot_report.py` | графики отчёта |
| `monitoring/` | Prometheus, Grafana provisioning и дашборд |
