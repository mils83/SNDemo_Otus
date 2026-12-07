# Дизайн: единый стек на Citus (консолидация docker-compose)

## Намерение и зачем

Сейчас в репозитории два расходящихся стека: основной `docker-compose.yml` на ванильном
PostgreSQL 18 (Redis, RabbitMQ, воркер ленты, WebSocket, мониторинг) и отдельный
`docker-compose.citus.yml` (координатор + два воркера, свой Redis/app/экспортеры,
мониторинг Citus), без RabbitMQ/WS и без метрик ленты. Из-за этого приходится помнить,
какое ДЗ на каком файле запускается, а прошлые отчёты и README ссылаются на разные
команды.

Задача — сделать **один канонический стек на Citus**, в котором работают все модули
(пользователи, лента, диалоги, WebSocket), а `docker-compose.citus.yml` оставить тонкой
совместимой заглушкой, чтобы старые команды из отчётов продолжали работать.

## Цели / не-цели / анти-цели

**Цели**

1. `docker-compose.yml` — единственный реальный стек: `coordinator` (Citus),
   `worker1`, `worker2`, `worker3` (профиль `scale`), `redis`, `rabbitmq`, `app`,
   `worker` (лента), `ws`, экспортеры, `prometheus`, `grafana` (профиль `monitoring`).
2. Координатор хранит локальные `users`, `friends`, `posts`, `write_test`; `messages`
   распределена по 8 шардам (`init.sql` + `scripts/dialog_schema.sql`).
3. Работают все прежние ДЗ одним запуском: лента и её кэш, WebSocket-доставка,
   диалоги и их тесты, решардинг под профилем `scale`.
4. Мониторинг объединён: один Prometheus собирает экспортеры Citus-узлов, RabbitMQ и
   метрики API/воркера/WS; оба дашборда (`Citus cluster`, `Online feed`) живы.
5. `docker-compose.citus.yml` — заглушка с `include: docker-compose.yml`, старые
   команды и имена сервисов (`coordinator`, `app`, `worker1`) продолжают работать.
6. README переписывается под один стек; прежние отчёты остаются историческими, их
   команды валидны через заглушку.

**Не-цели**

- Менять код приложения, схемы таблиц и REST-контракты.
- Трогать replication-стек (`docker-compose.replication.yml`) — он про streaming-
  репликацию на обычном PostgreSQL и остаётся отдельным.
- Переносить существующие данные: стенд лабораторный, данные пересоздаются скриптами.
- Сохранять PostgreSQL 18: Citus 14.2 идёт на PostgreSQL 17.

**Анти-цели (провал)**

- Остаются два независимых стека или дублирующиеся сервисы/порты.
- Ломается функциональность ленты, WS или диалогов при переходе на Citus.
- Старые команды README/отчётов перестают работать.
- В репозиторий попадают внутренние адреса/креды рабочего окружения.

## Ограничения

- Практические прогоны — на DockerHost по SSH (`.superpowers/remote-env.md`, не
  коммитится); README/отчёты — только `localhost`.
- Перед коммитом — проверка staged-файлов по `.superpowers/hygiene-pattern.txt`.
- Лабораторные креды (`postgres/postgres`, `social/social`, `admin/admin`) и
  `POSTGRES_HOST_AUTH_METHOD: trust` — осознанные упрощения, как раньше.
- Прошлое ДЗ по Citus должно воспроизводиться: тесты `tests/test_*` и скрипты
  решардинга запускаются внутри `app` без изменений.
- Свежие volume: старые данные основного стека и citus-стека не переносятся.

## Рассмотренные подходы

1. **Один основной compose на Citus + заглушка `docker-compose.citus.yml` с `include`
   (выбран, согласован).** Один запуск, один набор сервисов и портов, старые команды
   работают через include без дублирования конфигурации.
2. Оставить два стека и достроить citus-файл до полного набора сервисов — дублирование
   конфигурации и та же путаница, только в двух файлах.
3. Overlay-подход (`docker compose -f docker-compose.yml -f citus.yml ...`) — идиоматично
   для Compose, но каждая команда требует двух файлов и легко забыть второй; для
   лаборатории хуже, чем один файл.

## Проработанное «как»

### 1. Состав стека

| Сервис | Образ | Порты | Назначение |
| --- | --- | --- | --- |
| coordinator | citusdata/citus:14.2.0-pg17 | 5432 | координатор: локальные таблицы, `messages` distributed |
| db | postgres:17-alpine, `sleep infinity` | — | совместимость: только psql-клиент к coordinator (см. §5) |
| worker1, worker2 | тот же образ | — | шарды `messages` |
| worker3 | тот же образ, профиль `scale` | — | третий воркер для решардинга |
| redis | redis:7-alpine | 6379 | кэш ленты |
| rabbitmq | rabbitmq:3-management | 5672/15672/15692 | брокер и метрики |
| app | Dockerfile | 8000 | FastAPI; `DB_HOST=coordinator`, `REPLICA_URLS=""` |
| worker | тот же образ, `python feed_worker.py` | — | материализация ленты |
| ws | тот же образ, `uvicorn ws_gateway:app` | 8001–8003 | WebSocket-гейтвей |
| exporter-coordinator / worker1 / worker2 | postgres-exporter | — | метрики узлов |
| exporter-worker3 | postgres-exporter, профиль `scale` | — | метрика третьего воркера |
| prometheus / grafana | профиль `monitoring` | 9090/3000 | сбор метрик и дашборды |

`name: social`; у `worker` и `ws` нет `container_name` (масштабируются), у остальных —
предсказуемые имена `social_<service>`.

### 2. Схема и инициализация

- coordinator монтирует `init.sql` как `01-init.sql` и `scripts/dialog_schema.sql`
  как `02-dialog.sql`; зависит от `worker1`/`worker2` по healthy, потому что схема
  регистрирует их в `pg_dist_node`.
- `init.sql` не меняется: `users`, `friends`, `posts`, `write_test` — локальные.
- `messages` — распределённая (8 шардов, ключ `dialog_id`), как в прошлом ДЗ.
- `wal_level=logical` у всех узлов — без него не работает онлайн-решардинг.
- Named volumes: `citus_coordinator_data`, `citus_worker1_data`,
  `citus_worker2_data`, `citus_worker3_data`, `rabbitmq_data`, `prometheus_data`,
  `grafana_data`. Переход на свежие volume фиксируется в README (`down -v` при
  необходимости).

### 3. Конфигурация приложения

- `app`: `DB_HOST=coordinator`, `DB_PORT=5432`, `REPLICA_URLS=""`,
  `REDIS_URL=redis://redis:6379/0`, `RABBITMQ_URL=amqp://social:social@rabbitmq:5672/`.
- `worker`/`ws`: те же БД/Redis/RabbitMQ адреса, что сейчас, но `DB_HOST=coordinator`.
- `depends_on`: `app`/`worker` — coordinator healthy, redis started, rabbitmq healthy;
  `ws` — rabbitmq healthy; экспортеры — соответствующие узлы healthy.
- `scripts/` смонтирован в `app`; `tests/` тоже (как в citus-стеке), чтобы pytest
  запускался из контейнера.
- Сервис `db` — не база, а psql-клиент для старых команд: образ postgres:17-alpine,
  `entrypoint: ["sleep", "infinity"]`, env `PGHOST=coordinator`, `PGUSER=postgres`,
  `PGPASSWORD=postgres`, `PGDATABASE=social_network`, `container_name: social_db`.
  Портов и volume нет; сетевого алиаса `db` у coordinator НЕТ (иначе DNS-имя `db`
  указывало бы и на координатор, и на шим). `DB_HOST` везде — `coordinator`. В compose
  это явно помечено комментарием «совместимость, не база».

### 4. Мониторинг

- `monitoring/prometheus.yml` становится единственным конфигом: jobs `postgres`
  (exporters с метками `node=coordinator|worker1|worker2|worker3`), `rabbitmq`,
  `app`, `worker` (DNS SD :9101), `ws` (DNS SD :8000).
- `monitoring/prometheus.online-feed.yml` удаляется (его job'ы переезжают в общий
  файл); ссылок на него, кроме compose, нет.
- Grafana: прежний провижининг и оба дашборда (`citus.json`, `online-feed.json`).
- `exporters` и `worker3` живут под профилями: `monitoring` и `scale` соответственно,
  как в текущем citus-стеке.

### 5. Совместимость

- `docker-compose.citus.yml` — заглушка с явным `name: social` (проект не должен
  зависеть от каталога: иначе `exec app` из старой команды попадёт в другой проект,
  а volume получат чужие имена) и `include: docker-compose.yml`:

```yaml
# Совместимость со старыми командами: канонический стек — docker-compose.yml.
name: social
include:
  - docker-compose.yml
```

  Матрица старых команд:
  - `docker compose -f docker-compose.citus.yml up/exec app/--profile ...` — работают,
    project name и сервисы общие;
  - `docker compose exec db psql ...` и `docker exec social_db psql ...` — работают
    через psql-шим `db` (реальная база — `coordinator`; сетевого алиаса `db` нет,
    чтобы DNS-имя не указывало на два контейнера);
  - `docker compose exec coordinator psql ...` — работает напрямую;
  - README обновляется под канонические команды (`coordinator`), исторические отчёты
    не редактируются.
- Требуется Compose 2.20+ (секция `include`); на старте плана — pre-flight
  `docker compose version` с остановкой и понятным сообщением, если версия ниже.
- README: один запуск `docker compose --profile monitoring up -d --build`; профиль
  `scale` для третьего воркера; примечание про PostgreSQL 17, свежие volume и
  сервис-шим `db`.
- Перед первым запуском на стенде — `docker compose ls -a` и `docker volume ls`:
  остановить и удалить старые проекты обоих стеков (`docker compose -p <имя> down -v`)
  по фактическим именам, чтобы не переиспользовать старые данные и не конфликтовать
  портами. Существующие `social_rabbitmq_data`, `social_prometheus_data`,
  `social_grafana_data` переиспользуются намеренно: схемы и TSDB совместимы.

### 6. Проверка

1. `docker compose version` (≥ 2.20) и `docker compose config -q` для обоих файлов;
   `docker compose -f docker-compose.citus.yml config --format json` — project name
   `social`, набор сервисов совпадает с основным файлом.
2. Убрать старые проекты (`docker compose ls -a`, `docker compose -p <имя> down -v`),
   затем чистый запуск: `docker compose --profile monitoring up -d --build`; все
   сервисы healthy/running.
3. `psql` на координаторе: `pg_dist_node` — 2 узла, `pg_dist_partition` — `messages`
   распределена; `\d+ messages` на воркере.
4. Совместимость: `docker compose exec db psql -U postgres -d social_network -c
   "select 1"`, `docker exec social_db psql -U postgres -c "select 1"`,
   `docker compose exec coordinator psql -U postgres -c "select 1"`.
5. `docker compose exec app python -m pytest tests/ -v` — прежние тесты диалогов и
   шардирования зелёные.
6. `docker compose exec app python scripts/verify_feed.py` и `verify_ws.py` — лента,
   WebSocket и RabbitMQ работают на новом стеке.
7. Prometheus: targets `postgres` (coordinator/worker1/worker2), `rabbitmq`, `app`,
   `worker`, `ws` — up; оба дашборда в Grafana открываются.
8. `--profile scale`: worker3 и exporter-worker3 поднимаются, `pg_dist_node` — 3 узла;
   решардинг-скрипт можно запускать как раньше.
9. Старые команды через заглушку: `docker compose -f docker-compose.citus.yml exec
   app python -m pytest tests/ -v` и `... exec coordinator psql ...` — работают.

### 7. Порядок реализации

1. Переписать `docker-compose.yml`: coordinator/workers, объединить сервисы, env,
   volumes, healthchecks, профили.
2. Заглушка `docker-compose.citus.yml` (`include`).
3. Объединить Prometheus-конфиг, удалить `prometheus.online-feed.yml`.
4. Обновить README (запуск, профили, примечания).
5. Прогоны на DockerHost по разделу «Проверка», включая scale и старую команду.
6. Коммиты в `citus-single-stack`, проверка гигиены, отчёт не трогаем.

## Уточнения после проверки дизайна

1. Старые команды `exec db` и `docker exec social_db` сохраняются через сервис-шим
   `db` (psql-клиент к coordinator, не база); `exec coordinator` работает напрямую.
   Так исторические отчёты по ленте и репликации остаются воспроизводимыми.
2. Заглушка `docker-compose.citus.yml` явно задаёт `name: social` — иначе проект
   зависел бы от каталога, `exec app` смотрел бы в другой проект, а volume получили бы
   старые имена. План проверяет project name через `config`.
3. Требуется Compose 2.20+ (секция `include`); перед началом — pre-flight проверка
   версии. На DockerHost версия заведомо выше, fallback не нужен.
4. Старые проекты обоих стеков удаляются по фактическим именам (`docker compose ls
   -a`), чтобы не переиспользовать данные и не конфликтовать портами; общие
   `social_*` volume RabbitMQ/Prometheus/Grafana переиспользуются намеренно.

## Что отдано строителю

- Порядок сервисов в compose и точные healthcheck-параметры.
- Оставлять ли `container_name` у экспортеров (не влияет на контракт).
- Формулировки README и место примечания про PostgreSQL 17.
- Нужно ли добавлять `tests/` в volume у `app` (в citus-стеке был, в основном нет;
  для единого стека — да, чтобы pytest запускался как раньше).

## Сдача

- Ветка `citus-single-stack`; запуск: `docker compose --profile monitoring up -d
  --build` → API `localhost:8000`, Grafana `localhost:3000`, Prometheus
  `localhost:9090`, RabbitMQ UI `localhost:15672`.
- Профиль `scale` — третий воркер; `docker-compose.citus.yml` — совместимая заглушка.
