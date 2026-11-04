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

## Запуск с репликацией (ДЗ №9 «Репликация»)

Кластер: мастер `social_master:5432`, streaming-реплики `social_replica1:5433`
(`replica_a`) и `social_replica2:5434` (`replica_b`), compose-файл
`docker-compose.replication.yml`. Схема репликации, роутинг запросов, замеры
чтения, кворум и эксперимент с потерями транзакций описаны в отчёте
[`docs/reports/report_replication.md`](docs/reports/report_replication.md);
полный протокол воспроизведения — приложения A и B отчёта.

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
