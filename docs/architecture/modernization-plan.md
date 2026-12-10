# План модернизации: вывод legacy-сегмента

**Вне рамок учебного ДЗ по счётчикам.** Этот документ не входит в отчёт по
ДЗ и не является его частью.

**Статус:** предложено, не запланировано. Это дизайн-документ, а не план
реализации; отдельный implementation plan появится, когда задача будет взята
в работу. Сейчас код не меняется.

## 1. Контекст

В текущем стенде монолит `app` остаётся владельцем пользователей, авторизации,
друзей и постов. Чат `chat` уже вынесен и хранит диалоги в Tarantool, но:

- `/login`, регистрация, пароли и выдача JWT живут только в монолите;
- `chat` проверяет JWT сам, но для 404 получателя и старых токенов без `uid`
  ходит в Citus `users`;
- посты и лента постов остаются в монолите;
- счётчик постов обновляется из монолита best-effort;
- legacy `/dialog/*` — тонкий фасад в монолите, который проксирует в `chat` v1;
- Citus `messages` — baseline, Tarantool — основной backend диалогов;
  `migrate_dialogs.py` переносит историю только Citus → Tarantool.

Отсюда два разных утверждения, которые нельзя смешивать:

1. **Legacy и v1 диалогов не рассинхронизированы.** Оба пути попадают в один
   `chat.store` и один выбранный `DIALOGS_BACKEND`. Legacy — фасад, а не второй
   писатель.
2. **Настоящий блокер вывода legacy — auth/users и посты.** Пока монолит
   выдаёт JWT и владеет `users`/`posts`, его нельзя убрать, даже если удалить
   фасад `/dialog/*`.

## 2. Цель, не-цели, анти-цели

**Цель**

Вывести legacy-сегмент и перейти к сервисной архитектуре так, чтобы:

- пользователи, авторизация и JWT принадлежали отдельному `user-service`;
- посты принадлежали `post-service`, а лента и счётчик получали события;
- `chat` не ходил в Citus за пользователями;
- legacy-пути оставались совместимыми до миграции клиентов;
- у каждого домена был один писатель и один источник истины;
- монолит можно было удалить без потери данных и контрактов.

**Не-цели**

- Реализация в рамках текущего ДЗ по счётчикам.
- Zero-downtime переключение с первого дня.
- Переписывание `counter` или `chat` без необходимости.
- Мультирегион, шардирование пользователей, глобальные очереди.

**Анти-цели**

- Два писателя в `users` или `posts` (монолит и новый сервис одновременно).
- `chat` продолжает читать `users` из Citus после выноса user-service.
- Удаление монолита до выноса auth/users и постов.
- Dual-write без outbox, idempotency и сверки.
- Legacy-фасад становится вторым источником истины.
- Синхронизация Citus ↔ Tarantool «в обе стороны» без выбранного владельца.

## 3. Целевая архитектура

```text
клиент
  │  JWT
  ▼
nginx / API gateway
  ├── /v1/auth, /v1/users, /v1/friends ──► user-service ──► users DB
  ├── /v1/posts, /v1/feed ───────────────► post-service ──► posts DB
  │                                            └── outbox ──► RabbitMQ
  ├── /v1/dialogs ───────────────────────► chat ──► Tarantool-1/2
  └── /v1/counters ──────────────────────► counter ──► counter-db / counter-redis

legacy app (фасад, временно)
  ├── /login, /user/register ──► user-service
  ├── /post/* ─────────────────► post-service
  └── /dialog/* ───────────────► chat v1

RabbitMQ ──► feed worker ──► Redis ленты
         └─► ws ──► WebSocket-подписки
         └─► counter (posts:{author}, unread-события из чата)
```

### Владение доменами

| Домен | Владелец | Хранилище | Публичный контракт |
| --- | --- | --- | --- |
| Пользователи, пароли, JWT | `user-service` | PostgreSQL `users` | `/v1/auth/*`, `/v1/users/*`, JWKS |
| Друзья | `user-service` | PostgreSQL `friends` | `/v1/users/{id}/friends` |
| Посты | `post-service` | PostgreSQL `posts` | `/v1/posts/*` |
| Лента | `feed worker` | Redis | read-model, события `post.created` |
| Диалоги | `chat` | Tarantool | `/v1/dialogs/*` |
| Счётчики | `counter` | `counter-db`/`counter-redis` | `/v1/counters/*` |
| Уведомления | `ws` | RabbitMQ | WebSocket `/post/feed/posted` |

Правило: сервис не пишет в чужую БД. Всё межсервисное — API или событие.

## 4. Auth и пользователи

`user-service` становится единственным владельцем:

- регистрации, логина, хранения паролей и профилей;
- друзей (или отдельного `social-service`, если друзья обрастут своей логикой);
- выдачи JWT и ключей подписи.

Контракт:

- `POST /v1/auth/register`
- `POST /v1/auth/login`
- `POST /v1/auth/refresh` (если появятся refresh-токены)
- `GET /v1/users/{id}`
- `GET /v1/users/{id}/friends`
- `GET /.well-known/jwks.json`

JWT:

- `iss`, `aud`, `sub`, `uid`, `roles`, `exp`, `iat`;
- асимметричная подпись (RS256/ES256) и JWKS;
- короткий access-token, rotation ключей;
- остальные сервисы проверяют токен локально по публичным ключам;
- HS256 с общим секретом остаётся только как переходный режим на время миграции.

Зависимости:

- `chat` больше не делает `SELECT id FROM users` и не проверяет получателя
  прямым запросом в Citus. 404 получателя — вызов `user-service` с кэшем
  (read-only projection) или отдельный batch-эндпоинт;
- старые токены без `uid` прекращают поддерживаться после перехода; клиенты
  перелогиниваются;
- `app`/`/login` на время перехода — фасад в `user-service`.

## 5. Посты, лента и счётчик

`post-service` становится единственным писателем постов:

- `POST /v1/posts`, `PUT /v1/posts/{id}`, `DELETE /v1/posts/{id}`,
  `GET /v1/posts/{id}`, `GET /v1/feed`;
- в одной транзакции с постом пишется outbox-событие `post.created` /
  `post.deleted`;
- `feed worker` читает событие, получает друзей автора из `user-service`
  (или из кэша) и материализует ленты в Redis;
- `counter` получает `posts:{author}` ±1 идемпотентной командой с `event_key`;
- legacy `/post/*` в `app` — фасад в `post-service` с прежними кодами и телами;
- после cutover монолит не пишет в `posts` и не вызывает счётчик постов.

Почему так: посты — источник истины; лента и счётчик производны. Один писатель
и outbox убирают dual-write между монолитом и post-service. `counter` уже умеет
идемпотентные команды и reconciliation, поэтому второй producer встраивается
без изменения модели счётчиков.

## 6. Диалоги и Citus/Tarantool

Для диалогов синхронизация не нужна, потому что legacy и v1 уже используют один
`chat.store`. Нужны два отдельных шага:

1. **Убрать legacy-фасад.** После перевода клиентов на `/v1/dialogs/*` удалить
   `/dialog/*` из монолита. Данные не мигрируют: оба пути уже смотрят в chat.
2. **Убрать baseline Citus `messages`.** Выбрать окно, остановить записи,
   перенести историю `migrate_dialogs.py` (Citus → Tarantool), переключить
   `DIALOGS_BACKEND=tarantool`, проверить parity и убрать baseline. Обратной
   синхронизации нет.

Если нужен zero-downtime, альтернатива — dual-write через outbox и сверка,
но это отдельный, более дорогой проект. В базовом плане выбираем контролируемый
cutover, а не постоянный dual-write.

## 7. Этапы

### Этап 0. Контракты и границы

- Зафиксировать API `user-service` и `post-service`, JWT-claims, JWKS.
- Определить владельцев таблиц `users`, `friends`, `posts`, `messages`.
- Инвентаризировать клиентов legacy `/dialog/*`, `/post/*`, `/login`.
- Ввести feature flags и метрики для каждого пути.
- Заморозить новые legacy-only функции.

### Этап 1. `user-service` (блокирующий)

- Схема `users`/`friends`, регистрация, логин, JWT/JWKS.
- Перенос данных и переключение `/login`/`/user/register` на фасад.
- `chat`: убрать прямые запросы в Citus `users`, заменить на API/кэш.
- `post-service` (если уже есть) и `chat` валидируют JWT по JWKS.
- Контрактные тесты: старый `/login` и новый `/v1/auth/login` дают совместимый
  результат; 401/404 не меняются; rotation ключей не ломает сервисы.

### Этап 2. `post-service` и social graph

- Вынести `posts` и `friends` (друзья — в `user-service` или отдельный
  `social-service`).
- Ввести outbox `post.created`/`post.deleted`.
- Переключить `feed worker` на события и API друзей, убрать чтение `posts`
  из Citus.
- Перевести счётчик постов на producer в `post-service`; монолит больше не
  вызывает `posts:{author}`.
- Legacy `/post/*` — фасад; parity-тесты и cutover по feature flag.

### Этап 3. Чат и legacy-диалоги

- Перевести клиентов на `/v1/dialogs/*`.
- Удалить `/dialog/*` из монолита.
- Провести cutover Citus `messages` → Tarantool и убрать baseline.
- Убедиться, что `chat` не обращается к Citus за пользователями.

### Этап 4. Вывод монолита

- Nginx/API gateway маршрутизирует v1 напрямую в сервисы.
- Монолит остаётся только фасадом, затем удаляется.
- Финальная регрессия: auth, posts/feed, dialogs, counters, ws, старые контракты
  на время deprecation-окна.

## 8. Консистентность и миграция данных

- Один писатель на домен; межсервисные изменения — через outbox/события.
- Пользователи: dump/restore или логическая репликация в новый `users` DB,
  затем cutover; пароли и unique-индексы проверяются до переключения.
- Посты: перенос таблицы + outbox; лента перестраивается из источника истины;
  счётчик постов сверяется `reconcile_counters.py --namespace posts --all`.
- Друзья: перенос вместе с users; проверить симметричность и FK-инварианты.
- Диалоги: freeze → `migrate_dialogs.py` → parity → switch; без обратной
  синхронизации.
- Идемпотентность: `event_key`/`idempotency_key` для постов и счётчиков;
  reconciliation как страховка, а не замена outbox.
- Rollback: legacy-фасад и feature flag остаются до подтверждённой parity;
  destructive-шаги (удаление baseline/таблиц) — только после окна наблюдения.

## 9. API и совместимость

- Публичные v1-контракты версионируются; старые пути сохраняют коды/тела.
- `/login`, `/user/register`, `/post/*`, `/dialog/*` на время перехода —
  фасады; после deprecation-окна удаляются.
- Внутренние вызовы — service token/mTLS; пользовательский трафик — JWT.
- Ошибки: 401/403/404/409/422/503 сохраняют прежние смыслы.
- X-Request-Id и event_key проходят через все сервисы для трассировки.

## 10. Наблюдаемость и безопасность

- Метрики: JWT-ошибки, 401/403, latency auth, outbox backlog, migration lag,
  parity drift, ошибки фасадов.
- Трассировка: `request_id`, `user_id`, `event_key`.
- Секреты: JWKS rotation, отсутствие общего HS256 в проде, mTLS между сервисами,
  rate limiting на login/register, password policy.
- Аудит: кто и когда менял пользователей/посты; логирование без токенов и паролей.

## 11. Приёмка

- Контрактные тесты legacy vs v1 для login/users/posts/dialogs.
- Миграция users/posts/friends: count/checksum/parity, unique/FK.
- `chat` не делает запросов в Citus `users`; 404 получателя работает через
  user-service.
- `post-service` — единственный писатель `posts`; feed и counter сходятся.
- `DIALOGS_BACKEND=tarantool`; Citus `messages` baseline удалён после parity.
- Нагрузка/chaos: auth, posts, dialogs, counters; отсутствие dual-write.
- Rollback-тест: вернуть feature flag и фасад без потери данных.

## 12. Риски и ограничения

- Auth — cross-cutting: ошибка в JWT/JWKS блокирует все сервисы.
- Перенос пользователей чувствителен к паролям, unique-индексам и активным
  сессиям; нужен план перелогина.
- `feed worker` сейчас читает Citus `posts`; при выносе постов его нужно
  перевести на события/API до удаления таблицы.
- Друзья нужны и постам, и ленте; их владелец должен быть определён до
  post-service.
- Dual-write и обратная синхронизация Citus/Tarantool не входят в базовый
  план; при требовании zero-downtime это отдельный проект.
- Лабораторные креды/статические токены — только стенд; в проде нужны секреты,
  mTLS и rotation.
- План не имеет сроков и не запускается в рамках текущего ДЗ по счётчикам.

## 13. Что не делаем сейчас

- Не меняем код, compose, БД и контракты.
- Не добавляем user-service/post-service в текущую ветку.
- Не трогаем `counter`/`chat`: их контракты уже подходят для будущих
  producer-ов (outbox + идемпотентные команды).
- Не удаляем legacy-фасады и Citus baseline.

## 14. Ссылки

- Текущий отчёт: `docs/reports/report_counters.md`.
- Схема: `docs/reports/img/counters-architecture.png`.
- Дизайн счётчиков: `docs/superpowers/specs/2026-12-09-counters-design.md`.
- Код чата: `chat/main.py`, `chat/store.py`, `chat/relay.py`.
- Код монолита: `main.py` (users/posts/dialog facade).
