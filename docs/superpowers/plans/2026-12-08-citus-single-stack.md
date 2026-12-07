# Единый стек на Citus — план реализации

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Свести два стека в один канонический `docker-compose.yml` на Citus: координатор + воркеры + Redis + RabbitMQ + API + воркер ленты + WebSocket + мониторинг; `docker-compose.citus.yml` — совместимая заглушка через `include`.

**Architecture:** Координатор Citus хранит локальные `users/friends/posts/write_test`, `messages` распределена по 8 шардам (`init.sql` + `scripts/dialog_schema.sql`). Остальные сервисы переезжают из текущего основного compose без изменений кода. Мониторинг объединяется в один `prometheus.yml` (Citus-экспортеры + RabbitMQ + API + воркер + WS). Сервис-шим `db` (psql-клиент к координатору) сохраняет старые команды из отчётов.

**Tech Stack:** Docker Compose, Citus 14.2 (PG17), PostgreSQL, Redis, RabbitMQ, Python/FastAPI, Prometheus, Grafana.

**Spec:** `docs/superpowers/specs/2026-12-07-citus-single-stack-design.md`

## Global Constraints

- Ветка `citus-single-stack`; коммиты только в неё.
- Практические прогоны — на DockerHost по `.superpowers/remote-env.md` (не коммитится); README/отчёты — только `localhost`.
- Перед каждым коммитом — `git diff --cached` по паттернам `.superpowers/hygiene-pattern.txt`.
- Код приложения, схемы таблиц и REST-контракты не меняются.
- Replication-стек `docker-compose.replication.yml` не трогаем.
- Данные лабораторные: свежие Citus-volume; старые проекты обоих стеков удаляются по фактическим именам.
- Лабораторные креды (`postgres/postgres`, `social/social`, `admin/admin`, trust-аутентификация) сохраняются.
- Compose ≥ 2.20 (секция `include`) — pre-flight проверка на стенде.
- Прошлые отчёты не редактируются; их команды должны работать через заглушку и шим `db`.

## Review Focus

1. **Чистая инициализация Citus.** Ожидание: воркеры healthy до старта инициализации координатора, `pg_dist_node` — 2 узла, `messages` распределена, данные ленты/диалогов пишутся. Тест — Task 5, шаги 3–4 на свежих volume.
2. **Совместимость старых команд.** Ожидание: `docker compose -f docker-compose.citus.yml exec app ...`, `exec coordinator psql`, `exec db psql`, `docker exec social_db psql` работают и указывают на один и тот же проект/базу. Тест — Task 3 + Task 5.
3. **Лента и WebSocket на Citus.** Ожидание: `verify_feed.py` и `verify_ws.py` проходят без изменений кода. Тест — Task 5.
4. **Мониторинг после слияния конфигов.** Ожидание: Prometheus собирает postgres-экспортеры, RabbitMQ, API, воркер и WS; оба дашборда открываются. Тест — Task 2 + Task 5.
5. **Отсутствие второго стека.** Ожидание: `docker compose ls` не содержит двух конкурирующих проектов с теми же портами; заглушка не создаёт отдельные volume/контейнеры. Тест — Task 3 + Task 5.

---

### Task 1: Канонический `docker-compose.yml` на Citus

**Files:**
- Modify: `docker-compose.yml`

**Interfaces:**
- Produces services: `coordinator`, `worker1`, `worker2`, `worker3` (profile `scale`), `db` (psql-шим, `container_name: social_db`), `redis`, `rabbitmq`, `app`, `worker`, `ws`, `exporter-coordinator`, `exporter-worker1`, `exporter-worker2`, `exporter-worker3` (profile `scale`), `prometheus`, `grafana` (profile `monitoring`).
- Produces volumes: `citus_coordinator_data`, `citus_worker1_data`, `citus_worker2_data`, `citus_worker3_data`, `rabbitmq_data`, `prometheus_data`, `grafana_data`.
- Env `app`/`worker`: `DB_HOST=coordinator`, `REPLICA_URLS=""`, `REDIS_URL`, `RABBITMQ_URL`; `ws`: `RABBITMQ_URL`.

- [ ] **Step 1: Переписать compose**

- Корень: `name: social`.
- `coordinator`: `citusdata/citus:14.2.0-pg17`, `container_name: social_coordinator`, `command: ["postgres","-c","wal_level=logical"]`, env Postgres + `POSTGRES_HOST_AUTH_METHOD: trust`, port `5432`, mounts `./init.sql:/docker-entrypoint-initdb.d/01-init.sql:ro`, `./scripts/dialog_schema.sql:/docker-entrypoint-initdb.d/02-dialog.sql:ro`, volume `citus_coordinator_data:/var/lib/postgresql/data`, healthcheck `pg_isready`, network alias `db` (для старых `DB_HOST=db`), `depends_on` worker1/worker2 healthy.
- `worker1`/`worker2`/`worker3`: тот же образ, `wal_level=logical`, trust, свои volume и healthcheck; у `worker3` — `profiles: [scale]`, `container_name: social_worker3`.
- `db`: `postgres:17-alpine`, `container_name: social_db`, `entrypoint: ["sleep","infinity"]`, env `PGHOST=coordinator`, `PGUSER=postgres`, `PGPASSWORD=postgres`, `PGDATABASE=social_network`, без портов и volume; комментарий «совместимость, не база»; `depends_on` coordinator healthy.
- `redis`, `rabbitmq`: перенести из текущего основного compose как есть (порты 6379; 5672/15672/15692; healthcheck; `rabbitmq_data`; mounts `monitoring/rabbitmq/*`).
- `app`: текущий app, но `DB_HOST: coordinator`, `REPLICA_URLS: ""`, добавить volume `./tests:/app/tests`, depends_on coordinator healthy + redis started + rabbitmq healthy.
- `worker`: текущий сервис ленты, `DB_HOST: coordinator`; `ws`: текущий, без изменений кроме БД-независимости (ему нужен только RabbitMQ).
- Экспортеры: как в текущем citus-compose (`DATA_SOURCE_NAME` на coordinator/worker1/worker2; `exporter-worker3` под `profiles: [scale]`), `profiles: [monitoring]` у остальных.
- `prometheus`: `monitoring/prometheus.yml`, volume `prometheus_data`, профиль `monitoring`, зависит от экспортеров.
- `grafana`: профиль `monitoring`, провижининг и дашборды, `grafana_data`.
- Порты наружу: 5432, 6379, 5672/15672/15692, 8000, 8001-8003, 9090, 3000; у воркеров портов нет.

- [ ] **Step 2: Проверить конфиг локально (если есть Docker) или на стенде**

Run: `docker compose config -q`
Expected: без вывода.

- [ ] **Step 3: Синхронизировать и поднять на стенде**

```powershell
scp docker-compose.yml <docker-host>:<project-dir>/
ssh <docker-host> "cd <project-dir> && docker compose config -q && docker compose --profile monitoring up -d --build"
```
Expected: конфиг валиден; сервисы поднимаются.

- [ ] **Step 4: Базовая проверка Citus**

```powershell
ssh <docker-host> "cd <project-dir> && docker compose exec -T coordinator psql -U postgres -d social_network -c 'SELECT nodename, isactive FROM pg_dist_node ORDER BY nodename;' -c 'SELECT logicalrelid, partmethod FROM pg_dist_partition;'"
```
Expected: `worker1`, `worker2` активны; `messages` в `pg_dist_partition`.

- [ ] **Step 5: Commit**

```bash
git add docker-compose.yml
git commit -m "feat: switch canonical compose stack to Citus"
```

---

### Task 2: Объединённый конфиг Prometheus

**Files:**
- Modify: `monitoring/prometheus.yml`
- Delete: `monitoring/prometheus.online-feed.yml`

**Interfaces:**
- Produces jobs: `postgres` (exporter-coordinator/worker1/worker2/worker3 с label `node`), `rabbitmq` (`rabbitmq:15692`), `app` (`app:8000/metrics`), `worker` (DNS SD `worker`:9101), `ws` (DNS SD `ws`:8000, `/metrics`).

- [ ] **Step 1: Переписать `monitoring/prometheus.yml`**

Объединить текущие job'ы Citus (`postgres` с четырьмя targets и label `node`) и job'ы онлайн-ленты (`rabbitmq`, `app`, `worker`, `ws` с `refresh_interval: 5s`); `scrape_interval: 5s`, `evaluation_interval: 5s`.

- [ ] **Step 2: Удалить дублирующий конфиг**

`git rm monitoring/prometheus.online-feed.yml` (compose на него больше не ссылается после Task 1).

- [ ] **Step 3: Проверить на стенде**

```powershell
scp monitoring/prometheus.yml <docker-host>:<project-dir>/monitoring/
ssh <docker-host> "cd <project-dir> && docker compose --profile monitoring up -d prometheus && sleep 15 && curl -s http://localhost:9090/api/v1/label/job/values"
```
Expected: jobs `app, postgres, rabbitmq, worker, ws`; цели `up` (worker3 — down без профиля `scale`, это ожидаемо).

- [ ] **Step 4: Дашборды**

```powershell
ssh <docker-host> "cd <project-dir> && curl -s -u admin:admin 'http://localhost:3000/api/search?query=' | head -c 400"
```
Expected: `citus-cluster` и `online-feed` в списке.

- [ ] **Step 5: Commit**

```bash
git add monitoring/prometheus.yml
git commit -m "feat: merge Citus and online-feed monitoring into one Prometheus config"
```

---

### Task 3: Совместимая заглушка `docker-compose.citus.yml`

**Files:**
- Modify: `docker-compose.citus.yml` (полностью заменить содержимым-заглушкой)

**Interfaces:**
- Produces: `name: social` + `include: [docker-compose.yml]`; project name и сервисы совпадают с основным файлом.

- [ ] **Step 1: Записать заглушку**

```yaml
# Совместимость со старыми командами: канонический стек — docker-compose.yml.
# Оставлен для отчётов прошлых ДЗ и привычных команд вида
# `docker compose -f docker-compose.citus.yml exec app ...`.
name: social
include:
  - docker-compose.yml
```

- [ ] **Step 2: Проверить, что проект и сервисы те же**

```powershell
ssh <docker-host> "cd <project-dir> && docker compose -f docker-compose.citus.yml config --format json | python3 -c 'import json,sys; d=json.load(sys.stdin); print(d[\"name\"], sorted(d[\"services\"]))'"
```
Expected: `social` и тот же набор сервисов, что у основного файла.

- [ ] **Step 3: Проверить старые формы команд**

```powershell
ssh <docker-host> "cd <project-dir> && docker compose -f docker-compose.citus.yml exec -T app python -c 'print(1)' && docker compose exec -T coordinator psql -U postgres -c 'select 1' && docker compose exec -T db psql -U postgres -c 'select 1' && docker exec social_db psql -U postgres -c 'select 1'"
```
Expected: четыре успешных вывода.

- [ ] **Step 4: Commit**

```bash
git add docker-compose.citus.yml
git commit -m "feat: turn citus compose into compatibility stub"
```

---

### Task 4: README под единый стек

**Files:**
- Modify: `README.md`

- [ ] **Step 1: Обновить раздел запуска**

Один запуск: `docker compose --profile monitoring up -d --build`; описать координатор/воркеров, профиль `scale`, порты; примечание: PostgreSQL теперь 17 (Citus 14.2), volume свежие (при необходимости `docker compose down -v`), сервис `db` — psql-шим для совместимости, реальная база — `coordinator`.

- [ ] **Step 2: Обновить разделы ДЗ**

- «Лента»: команды без изменений, но БД — `coordinator` (миграция `scripts/feed_schema.sql` через `exec -T coordinator psql`, если нужно).
- «Диалоги»: команды без `-f docker-compose.citus.yml`; pytest — `docker compose exec app python -m pytest tests/ -v`; решардинг — `--profile scale`; `init.sql` + `dialog_schema.sql` монтируются автоматически.
- «Онлайн-лента»: без изменений по сути, запуск тот же.
- Добавить короткий блок «Совместимость»: `docker-compose.citus.yml` — заглушка, `db`/`social_db` — psql-клиент.

- [ ] **Step 3: Проверить, что старых команд не осталось**

```powershell
Select-String -Path README.md -Pattern 'docker-compose.citus.yml'
```
Expected: только упоминания в блоке «Совместимость» (не в инструкциях).

- [ ] **Step 4: Commit**

```bash
git add README.md
git commit -m "docs: describe the single Citus stack in README"
```

---

### Task 5: Полная проверка на стенде

**Files:** нет (только исправления, если найдутся).

- [ ] **Step 1: Pre-flight и очистка старых проектов**

```powershell
ssh <docker-host> "docker compose version && docker compose ls -a && docker volume ls"
```
Остановить и удалить старые проекты обоих стеков по фактическим именам (`docker compose -p <имя> down -v`), чтобы не было конфликтов портов и чужих данных. Общие `social_rabbitmq_data`, `social_prometheus_data`, `social_grafana_data` не удалять.

- [ ] **Step 2: Чистый запуск**

```powershell
ssh <docker-host> "cd <project-dir> && docker compose --profile monitoring up -d --build"
ssh <docker-host> "cd <project-dir> && docker compose ps --format '{{.Name}} {{.Status}}'"
```
Expected: все сервисы running/healthy.

- [ ] **Step 3: Схема Citus**

```powershell
ssh <docker-host> "cd <project-dir> && docker compose exec -T coordinator psql -U postgres -d social_network -c \"SELECT nodename, isactive FROM pg_dist_node ORDER BY nodename;\" -c \"SELECT count(*) FROM pg_dist_partition WHERE logicalrelid='messages'::regclass;\""
```
Expected: 2 активных узла, распределение `messages` есть.

- [ ] **Step 4: Тесты и скрипты ДЗ**

```powershell
ssh <docker-host> "cd <project-dir> && docker compose exec -T app python -m pytest tests/ -v"
ssh <docker-host> "cd <project-dir> && docker compose exec -T app python scripts/verify_feed.py"
ssh <docker-host> "cd <project-dir> && docker compose exec -T app python scripts/verify_ws.py"
```
Expected: pytest зелёный, verify_feed 15/15, verify_ws 4/4.

- [ ] **Step 5: Мониторинг**

```powershell
ssh <docker-host> "cd <project-dir> && curl -s http://localhost:9090/api/v1/label/job/values && curl -s -u admin:admin 'http://localhost:3000/api/search?query=' | head -c 300"
```
Expected: все job'ы, оба дашборда; targets `up` (кроме worker3 без `scale`).

- [ ] **Step 6: Профиль scale и решардинг-стенд**

```powershell
ssh <docker-host> "cd <project-dir> && docker compose --profile scale --profile monitoring up -d"
ssh <docker-host> "cd <project-dir> && docker compose exec -T coordinator psql -U postgres -d social_network -c \"SELECT count(*) FROM pg_dist_node;\""
```
Expected: worker3 и exporter-worker3 подняты, 3 узла в `pg_dist_node`.

- [ ] **Step 7: Совместимость через заглушку**

```powershell
ssh <docker-host> "cd <project-dir> && docker compose -f docker-compose.citus.yml exec -T app python -c 'print(1)' && docker compose exec -T db psql -U postgres -c 'select 1'"
```
Expected: успешные выводы.

- [ ] **Step 8: Commit исправлений (если были)**

```bash
git add -A
git commit -m "fix: adjustments after full-stack verification"
```

---

### Task 6: Гигиена и финальное ревью ветки

- [ ] **Step 1: Скан диффа**

```powershell
git diff dev..HEAD | Select-String -Pattern (Get-Content .superpowers/hygiene-pattern.txt)
```
Expected: пусто.

- [ ] **Step 2: Итоговый прогон (кратко)**

`docker compose config -q`, `docker compose -f docker-compose.citus.yml config -q`, `docker compose ps` — без ошибок; pytest/verify скрипты зелёные (из Task 5).

- [ ] **Step 3: Финальное ревью ветки**

Native-режим: свежий ревьюер на весь diff `dev..citus-single-stack`; Critical/Important — один проход исправлений с проверкой, Minor — в журнал. Исправления коммитятся в `citus-single-stack` до раскатки.

---

### Task 7: Раскатка единого стека по всем веткам

**Files:** git-ветки (код не меняется).

**Preconditions:** Task 5 зелёный; рабочее дерево чистое; `citus-single-stack` содержит все коммиты консолидации.

**Матрица раскатки:**

| Ветка | Действие | Ожидаемые конфликты | Итог |
| --- | --- | --- | --- |
| `hw-online-feed` | `merge --no-ff citus-single-stack` | нет (ветка — предок) | онлайн-лента на новом стеке |
| `hw-in-memory` | `merge --no-ff citus-single-stack` | нет (разные файлы) | пауза по In-Memory сохранена, дизайн не тронут |
| `dev` | `merge --no-ff citus-single-stack` | `README.md`: в dev есть свой docs-коммит; взять версию из ветки (`git checkout --theirs README.md`) | dev — актуальный стек |
| `main` | `merge --no-ff dev` | `README.md` — так же взять версию из dev | main содержит все ДЗ и единый стек |

- [ ] **Step 1: Обновить feature-ветки**

```bash
git checkout hw-online-feed
git merge --no-ff citus-single-stack -m "merge: single Citus stack"
git checkout hw-in-memory
git merge --no-ff citus-single-stack -m "merge: single Citus stack"
```
Expected: без конфликтов; `docker compose config -q` в каждой ветке.

- [ ] **Step 2: Обновить dev**

```bash
git checkout dev
git merge --no-ff citus-single-stack -m "merge: single Citus stack into dev"
# при конфликте README:
git checkout --theirs README.md
git add README.md
git commit --no-edit
docker compose config -q
```
Expected: `dev` содержит единый стек; README — версия из ветки.

- [ ] **Step 3: Обновить main**

```bash
git checkout main
git merge --no-ff dev -m "merge: dev with single Citus stack into main"
# при конфликте README — как в Step 2
docker compose config -q
```
Expected: `main` содержит все ДЗ и единый стек.

- [ ] **Step 4: Проверить идентичность стека на всех ветках**

```bash
for b in main dev hw-online-feed hw-in-memory citus-single-stack; do
  echo "$b"
  for f in docker-compose.yml docker-compose.citus.yml monitoring/prometheus.yml; do
    git show "$b:$f" | sha256sum
  done
done
```
Expected: хэши одинаковы во всех ветках для этих трёх файлов.

- [ ] **Step 5: Запушить все ветки**

```bash
git push origin main dev
git push -u origin citus-single-stack hw-online-feed hw-in-memory
```
Expected: успешный push; при отказе (non-fast-forward) — остановиться и разобраться, force не использовать.

- [ ] **Step 6: Зафиксировать в журнале**

Записать в ledger: какие ветки обновлены, куда запушены, что при возврате к In-Memory дизайн нужно актуализировать под Citus (`DB_HOST=coordinator`).
