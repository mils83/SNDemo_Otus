# Социальная сеть: Базовый скелет (ДЗ)

Проект представляет собой монолитное приложение на FastAPI с базой данных PostgreSQL.
В качестве доступа к БД используется чистый драйвер `psycopg2` (без ORM).

## Требования

- Docker и Docker Compose
- Python 3.10+

## Запуск приложения

1. **Запуск базы данных PostgreSQL:**
   Выполните команду в корне проекта:

    ```bash
    docker-compose up -d
    ```

База данных поднимется на `localhost:5432`, скрипт `init.sql` выполнится автоматически.

2. **Установка зависимостей Python:**\
   Рекомендуется использовать виртуальное окружение:

   ```bash
   python -m venv venv
   source venv/bin/activate  # для Windows: venv\Scripts\activate
   pip install -r requirements.txt
   ```

3. **Запуск приложения:**

   ```bash
   python main.py
   ```

   Приложение будет доступно по адресу: `http://localhost:8000`\
   Документация Swagger UI: `http://localhost:8000/docs`

## Тестирование через Postman

1. Импортируйте файл `postman_collection.json` в Postman.
2. Выполните запрос **"1. Register User"** для создания анкеты.
3. Выполните запрос **"2. Login"**. Скрипт в Postman автоматически сохранит полученный токен в переменные коллекции.
4. Выполните запрос **"3. Get User by ID"** для просмотра анкеты (в заголовках уже подставится Bearer токен).

## Эксперимент с потерями транзакций (ДЗ №9 «Репликация»)

Кластер: мастер `social_master:5432`, реплики `social_replica1:5433`
(`replica_a`) и `social_replica2:5434` (`replica_b`), синхронный кворум
`FIRST 1` включён (`ALTER SYSTEM` на мастере, см. отчёт, раздел 5). Docker —
на удалённом хосте `<REMOTE_HOST>` (репо синхронизировано в
`/home/<REMOTE_USER>/<REMOTE_DIR>`), приложение — локально. Воспроизведение «с нуля»:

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

4. Через ~15 c после старта клиента — kill мастера (аналог kill -9):

    ```powershell
    ssh <REMOTE_USER>@<REMOTE_HOST> "docker compose -f /home/<REMOTE_USER>/<REMOTE_DIR>/docker-compose.replication.yml kill -s KILL db-master"
    ```

5. Дождаться самостоятельного завершения клиента (подвисшие записи
   доезжают клиентским таймаутом 30 c — запуск может длиться дольше 60 c).

6. Ручной промоушен самой продвинутой реплики:

    ```powershell
    pwsh -File scripts\promote_replica.ps1
    ```

   Скрипт сравнивает `pg_last_wal_replay_lsn()` реплик (ничья →
   `social_replica1`), делает `pg_promote(wait_seconds := 60)`, ждёт
   `pg_is_in_recovery() = f`, ставит на новом мастере
   `wal_keep_size = '1GB'` и печатает `PROMOTED=<container>` /
   `MASTER_PORT=<5433|5434>`. Промоушенный узел **не пересоздавать** — его
   PGDATA в слое контейнера, `up`/`restart` означает потерю всех данных.

7. Переподключение выжившего слейва (контейнер пересоздаётся, fresh
   basebackup от нового мастера — `MASTER_HOST: db-replica-1` из
   `docker-compose.failover.yml`; здесь промоушен получил `social_replica1`):

    ```powershell
    ssh <REMOTE_USER>@<REMOTE_HOST> "cd /home/<REMOTE_USER>/<REMOTE_DIR> && docker compose -f docker-compose.replication.yml -f docker-compose.failover.yml rm -sf db-replica-2 && docker compose -f docker-compose.replication.yml -f docker-compose.failover.yml up -d db-replica-2"
    ```

   Внимание: `depends_on` может поднять убитый старый мастер — остановите
   его обратно (`docker compose -f docker-compose.replication.yml stop
   db-master`), чтобы не осталось двух независимых primary. Готовность
   слейва: `SELECT pg_is_in_recovery();` → `t`, `pg_stat_wal_receiver.status`
   → `streaming`.

8. Кворум на новом мастере **не наследуется** (настройка жила в
   `postgresql.auto.conf` старого мастера и не переносится streaming-репликацией
   вместе с basebackup, сделанным раньше) — включается явно:

    ```sql
    ALTER SYSTEM SET synchronous_standby_names = 'FIRST 1 (replica_a, replica_b)';
    SELECT pg_reload_conf();
    ```

   Проверка: `SELECT application_name, state, sync_state FROM pg_stat_replication;`
   на новом мастере → выживший слейв `streaming` / `sync`.

9. Перезапуск бекенда на новую топологию (мастер 5433, слейв 5434):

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
    `lost = 0` — все подтверждённые кворумом транзакции пережили failover
    (подробности в `docs/reports/report_replication.md`, раздел 6).

## ДЗ №9 «Репликация»: поднятие кластера и воспроизведение с нуля

Схема кластера, роутинг запросов и все замеры описаны в отчёте
[`docs/reports/report_replication.md`](docs/reports/report_replication.md).
Кластер: мастер `social_master:5432`, streaming-реплики `social_replica1:5433`
(`replica_a`) и `social_replica2:5434` (`replica_b`), compose-файл
`docker-compose.replication.yml`.

### Поднятие кластера

В этой ДЗ Docker-демон — удалённый хост `<REMOTE_HOST>`: все docker-операции
выполняются через обёртку `scripts/docker-remote.ps1` (по ssh, репо
синхронизируется в `/home/<REMOTE_USER>/<REMOTE_DIR>`). При наличии локального Docker те же
команды работают локально без обёртки — ниже оба варианта.

**Вариант А — удалённый Docker-хост (как в этой ДЗ):**

```powershell
pwsh -File scripts/docker-remote.ps1 -Sync
pwsh -File scripts/docker-remote.ps1 -Compose docker-compose.replication.yml -Command "up -d"
```

**Вариант Б — локальный Docker:**

```bash
docker compose -f docker-compose.replication.yml up -d
```

Готовность кластера: на мастере
`SELECT application_name, state, sync_state FROM pg_stat_replication;` — обе
реплики `streaming`; на репликах `SELECT pg_is_in_recovery();` → `t`.

Примечание: `POSTGRES_HOST_AUTH_METHOD: trust` в compose-файлах — осознанная
лабораторная настройка ДЗ (для простоты репликации); в проде не использовать
(SCRAM-PASSWORD + отдельный pg_hba).

### Запуск бекенда

- **Дефолтный одиночный режим** (базовый `docker-compose up -d`, один узел
  `localhost:5432`) — без переменных окружения. `REPLICA_URLS` по умолчанию
  смотрит на `localhost:5433,5434`; недоступные реплики пропускаются, и
  запросы уходят в пул мастера:

    ```bash
    python main.py
    ```

- **Режим кластера** — мастер через `DB_HOST`/`DB_PORT`, чтение через
  `REPLICA_URLS` (список `host:port` через запятую):

    ```powershell
    $env:DB_HOST='<REMOTE_HOST>'; $env:REPLICA_URLS='<REMOTE_HOST>:5433,<REMOTE_HOST>:5434'
    venv\Scripts\python.exe main.py
    ```

### Последовательность воспроизведения «с нуля»

1. **Базовая линия (before) — одиночный узел.** Поднять базовый
   `docker-compose.yml` (контейнер `social_db`, порт 5432: локально — вариант
   Б, на удалённом хосте — вариант А с `-Compose docker-compose.yml`),
   сгенерировать данные и накатить индексы:

    ```powershell
    $env:DB_HOST='<REMOTE_HOST>'
    venv\Scripts\python.exe scripts\generate_data.py
    ssh <REMOTE_USER>@<REMOTE_HOST> "cd /home/<REMOTE_USER>/<REMOTE_DIR> && cat scripts/create_indexes.sql | docker exec -i social_db psql -U postgres -d social_network -Atf -"
    ```

2. **Бекенд одиночного режима** (только `DB_HOST`, без `REPLICA_URLS`) и
   before-замер чтения (mix 0.3, окно 15 с, уровни 1/10/100/1000):

    ```powershell
    venv\Scripts\python.exe scripts\load_test.py --all --duration 15 --warmup 5 --mix 0.3 --phase before --tag repl --out docs\reports\replication\readload_before.csv
    ```

3. **Кластер** — «Поднятие кластера» выше (вариант А или Б).

4. **Данные и индексы на мастер кластера** (на реплики доедут репликацией;
   контроль: `SELECT count(*) FROM users` = `1000000` на всех трёх узлах):

    ```powershell
    $env:DB_HOST='<REMOTE_HOST>'
    venv\Scripts\python.exe scripts\generate_data.py
    ssh <REMOTE_USER>@<REMOTE_HOST> "cd /home/<REMOTE_USER>/<REMOTE_DIR> && cat scripts/create_indexes.sql | docker exec -i social_master psql -U postgres -d social_network -Atf -"
    ```

5. **Кворум `FIRST 1`** на мастере (на локальном Docker ssh-команды шагов
   1, 4 и 5 заменяются локальным `cat ... | docker exec -i ...`):

    ```powershell
    ssh <REMOTE_USER>@<REMOTE_HOST> "cd /home/<REMOTE_USER>/<REMOTE_DIR> && cat replication/enable_quorum.sql | docker exec -i social_master psql -U postgres -d social_network -Atf -"
    ```

   Проверка: `sync_state` подтверждающей реплики — `sync`, второй —
   `potential`.

6. **Бекенд режима кластера** (см. «Запуск бекенда») и after-замер чтения —
   та же команда с `--phase after` и `--out ...\readload_after.csv`:

    ```powershell
    venv\Scripts\python.exe scripts\load_test.py --all --duration 15 --warmup 5 --mix 0.3 --phase after --tag repl --out docs\reports\replication\readload_after.csv
    ```

7. **Эксперимент с потерями транзакций** (kill мастера под write-нагрузкой,
   промоушен реплики, переподключение слейва, `verify_loss`) — полный протокол
   из десяти шагов в разделе «Эксперимент с потерями транзакций» выше.

Примечание (Minor из ревью): команда пере-подключения слейва
`rm -sf db-replica-2` из протокола привязана к конкретному промоушену (выше
повышалась `social_replica1`, выживал второй слейв `social_replica2`).
Пере-подключай ВТОРОЙ слейв, НИКОГДА не промоушенный узел — его PGDATA в слое
контейнера, пересоздание означает потерю всех данных нового мастера.
