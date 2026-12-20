# Текущее состояние: UML-модель

**Статус:** описывает реализованный стек, а не целевое состояние после
модернизации. Целевые диаграммы появятся после реализации
[плана модернизации](modernization-plan.md); сам план вынесен за рамки ДЗ.

Документ идёт от общего к частному:

1. use case — кто и какие сценарии вызывает;
2. component — какие сервисы и хранилища участвуют;
3. deployment — где это запущено и на каких портах;
4. sequence — авторизация, посты/лента, legacy-диалоги, v1-диалоги и unread.

Диаграммы нарисованы в PlantUML; исходники лежат в `uml/*.puml`, картинки — в
`uml/*.png`. Для каждой схемы есть ссылка на полноразмерное изображение.

## 1. Use case: пользовательские и служебные сценарии

![Use case: текущие сценарии](uml/01-use-case.png)

[Открыть в полном размере](uml/01-use-case.png)

Акторы:

- **Пользователь** — регистрация, вход, профиль, друзья, посты, лента, диалоги,
  unread, WebSocket.
- **Сервис-производитель** (`app`/`chat`) — идемпотентные команды в счётчики;
  счётчики закрыты service token, а не пользовательским JWT.
- **Ops/скрипты** — сверка `reconcile_counters.py`.

`<<include>> JWT` у профиля, постов, legacy- и v1-диалогов, unread и WS
показывает главное: пользователь не «стучится в эндпоинт без токена» — токен
выдаёт `/login`, после чего он предъявляется в `Authorization: Bearer`.
`legacy /dialog/*` включает фасад в `chat` v1; `v1` и unread включают работу
со счётчиками через outbox/read.

## 2. Component: сервисы и интерфейсы

![Component: сервисы и интерфейсы](uml/02-component.png)

[Открыть в полном размере](uml/02-component.png)

На диаграмме — только сервисы и интерфейсы, без хранилищ: так компоненты
не слипаются. Зависимости от данных — в таблице ниже.

- `app` — legacy-монолит: `/login`, `/user/*`, `/friend/*`, `/post/*`, `/feed`,
  а `/dialog/*` — фасад в `chat` v1;
- `chat` — v1-диалоги и unread; проверяет JWT тем же секретом, но для 404
  получателя и старых токенов ходит в Citus `users`;
- `counter` — доменно-нейтральные счётчики; `counter-relay` доставляет
  `counter_outbox` из Tarantool;
- `feed worker` и `ws` — лента постов и WebSocket-уведомления;
- `RabbitMQ` — `post.created` и `ws.events`.

| Компонент | Хранилище/брокер | Что делает |
| --- | --- | --- |
| `app` | Citus | users, friends, posts, baseline `messages` |
| `app` | `counter` | best-effort `posts:{author}` ±1 |
| `app` | RabbitMQ | публикует `post.created` |
| `chat` | Citus | `users` для 404 и старых токенов (текущая связка) |
| `chat` | Tarantool | dialogs, `read_state`, `counter_outbox` |
| `chat` | `counter` | читает unread |
| `counter-relay` | Tarantool | читает `counter_outbox` |
| `counter-relay` | `counter` | применяет идемпотентные команды |
| `feed worker` | Citus, Redis, RabbitMQ | читает посты/друзей, пишет ленты, публикует `ws.events` |
| `ws` | RabbitMQ | подписки на `ws.events` |
| `counter` | `counter-db`, `counter-redis` | durable-значения и кэш |
| `chat` | `counter` | читает unread для клиентских `/v1/.../unread` |
| `scripts/show_counters.py`, `scripts/reconcile_counters.py` | `counter` | читают значения для отображения и `fresh=1`-сверки |

Legacy- и v1-диалоги используют один `chat.store` и один выбранный
`DIALOGS_BACKEND`, поэтому между ними нет отдельной синхронизации. Citus
`messages` — baseline, Tarantool — основной backend; обратной синхронизации
Citus ↔ Tarantool нет.

## 3. Deployment: контейнеры и порты

![Deployment: Docker host](uml/03-deployment.png)

[Открыть в полном размере](uml/03-deployment.png)

| Компонент | Контейнеры | Доступ | Роль |
| --- | --- | --- | --- |
| nginx | `social_nginx` | `localhost:8080`, `localhost:8081` | вход в app и counter |
| app | `social-app-*` | `app:8000` внутри сети | legacy REST, auth, users, posts, feed, facade |
| chat | `social-chat-*` | `localhost:8100` | v1 dialogs/unread |
| counter | `social-counter-*` | `counter:8000` внутри сети | `/v1/counters` |
| counter-relay | `counter-relay` | `:9101` metrics | outbox Tarantool → counter |
| worker | `social-worker-*` | внутри сети | материализация лент |
| ws | `social-ws-*` | `localhost:8001-8003` | WebSocket `/post/feed/posted` |
| coordinator | `social_coordinator` | `localhost:5432` | Citus master |
| coordinator-replica-1/2 | `social_coord_replica1/2` | внутри сети | streaming standby |
| worker1/2 | `social_worker1/2` | внутри сети | Citus workers |
| haproxy | `social_haproxy` | `localhost:8404` stats | rw `:5432`, ro `:5433` |
| tarantool-1/2 | `social_tarantool_1/2` | `localhost:3301/3302` | диалоги |
| redis | `social_redis` | `localhost:6379` | кэш ленты |
| counter-db | `counter-db` | внутри сети | PostgreSQL счётчиков |
| counter-redis | `counter-redis` | внутри сети | кэш счётчиков |
| rabbitmq | `social_rabbitmq` | `localhost:5672`, UI `:15672` | события |
| prometheus/grafana | профиль monitoring | `localhost:9090/3000` | метрики и дашборды |

Volumes: `citus_coordinator_data`, `citus_worker*_data`,
`coordinator_replica*_data`, `tarantool_data_1/2`, `counter_db_data`,
`rabbitmq_data`, `prometheus_data`, `grafana_data`.

## 4. Sequence: авторизация и legacy API

![Sequence: login/JWT, users, friends, posts, feed](uml/04-sequence-auth-users-posts.png)

[Открыть в полном размере](uml/04-sequence-auth-users-posts.png)

Сценарий показывает, откуда берутся токены:

1. `POST /user/register` создаёт пользователя в Citus.
2. `POST /login` проверяет пароль и возвращает JWT с `sub` и `uid`.
3. С этим JWT пользователь вызывает `/user/*`, `/friend/*`, `/post/create`,
   `/post/feed`.
4. `app` читает/пишет Citus; лента читается из Redis.

`chat` проверяет тот же JWT общим секретом, но не выдаёт его. `counter`
пользовательским JWT не пользуется: его `/v1` закрыт service token.

## 5. Sequence: пост, RabbitMQ, лента и WS

![Sequence: post.created → worker → feed/WS](uml/05-sequence-feed-ws.png)

[Открыть в полном размере](uml/05-sequence-feed-ws.png)

`POST /post/create` пишет пост в Citus и публикует `post.created` в RabbitMQ.
`feed worker` читает пост и друзей, материализует ленты в Redis и публикует
`ws.events`; `ws` доставляет событие подписчику. Если RabbitMQ недоступен,
`app` делает синхронный fallback в Redis и ленты.

## 6. Sequence: legacy-диалоги (`/dialog/*`)

![Sequence: legacy dialog send/list](uml/06-sequence-legacy-dialog.png)

[Открыть в полном размере](uml/06-sequence-legacy-dialog.png)

`/dialog/{id}/send` и `/dialog/{id}/list` — тонкий фасад: `app` проксирует их в
`chat` v1. `chat` проверяет JWT, для 404 получателя смотрит Citus `users` и
работает с Tarantool. `dialog_send` пишет сообщение и `counter_outbox` одной
транзакцией. Формат старого API сохраняется, данные те же, что в v1.

## 7. Sequence: v1-диалоги, unread и счётчик

![Sequence: v1 dialog, unread, outbox → counter](uml/07-sequence-v1-dialog-unread.png)

[Открыть в полном размере](uml/07-sequence-v1-dialog-unread.png)

Это рекомендуемая основа для диаграммы в отчёте по счётчикам:

1. Пользователь отправляет сообщение через `/v1/dialogs/{id}/messages` с JWT.
2. `chat` пишет сообщение и `counter_outbox` в Tarantool одной транзакцией.
3. `counter-relay` читает outbox и вызывает `/v1/counters/apply` с
   `idempotency_key = event_key`; `counter` обновляет `counter-db` и кэш.
4. `GET /v1/users/me/unread` или `/v1/dialogs/{id}/unread` читает значение из
   `counter`; при недоступном counter — fallback на фактический подсчёт.
5. `POST /v1/dialogs/{id}/read` обновляет `read_state` и создаёт outbox `-k`.

JWT сюда приходит из sequence 4 (`/login`); chat проверяет подпись общим
секретом. Получатель пока проверяется в Citus `users` — это текущая связка,
которая исчезнет после выноса `user-service`.

## 8. Что именно не синхронизируется

- Legacy- и v1-диалоги — **один** `chat.store` и один backend; отдельной
  синхронизации между ними нет и не требуется.
- Citus `messages` и Tarantool — baseline и основной backend; перенос
  `migrate_dialogs.py` идёт только Citus → Tarantool, обратной синхронизации нет.
- Посты сейчас только в монолите; отдельного v1 API постов нет. Второго
  писателя постов в текущем состоянии не существует.
- `counter` — производное хранилище; истина для unread — Tarantool
  `messages`/`read_state`, для posts — Citus `posts`.

## 9. Ограничения текущего состояния

- Пользователи, пароли и выдача JWT — только в `app`; `chat` зависит от Citus
  `users` для 404 и старых токенов.
- Посты, друзья и лента — в монолите; `post-service` ещё нет.
- Счётчик постов обновляется из монолита best-effort; outbox у постов нет.
- `counter` не публикует host-портов; пользователь читает unread через `chat`.
- `counter` масштабируется, но `counter-relay` — один экземпляр.
- `DIALOGS_BACKEND=postgres` — режим сравнения; новые read/unread в нём
  отвечают 501.

План выноса auth/users и постов — в
[плане модернизации](modernization-plan.md) (вне рамок ДЗ).

## 10. Источники

| Диаграмма | PlantUML |
| --- | --- |
| Use case | [`uml/01-use-case.puml`](uml/01-use-case.puml) |
| Component | [`uml/02-component.puml`](uml/02-component.puml) |
| Deployment | [`uml/03-deployment.puml`](uml/03-deployment.puml) |
| Auth/users/posts | [`uml/04-sequence-auth-users-posts.puml`](uml/04-sequence-auth-users-posts.puml) |
| Feed/WS | [`uml/05-sequence-feed-ws.puml`](uml/05-sequence-feed-ws.puml) |
| Legacy dialog | [`uml/06-sequence-legacy-dialog.puml`](uml/06-sequence-legacy-dialog.puml) |
| V1 dialog/unread | [`uml/07-sequence-v1-dialog-unread.puml`](uml/07-sequence-v1-dialog-unread.puml) |

Рендер: `java -jar plantuml.jar -charset UTF-8 -tpng uml/*.puml`.
