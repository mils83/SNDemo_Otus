-- Схема counter-db (ДЗ «Сервис счётчиков»).
-- Монтируется в docker-entrypoint-initdb.d; выполняется идемпотентно.

CREATE TABLE IF NOT EXISTS counters (
    namespace  text        NOT NULL,
    key        text        NOT NULL,
    value      bigint      NOT NULL DEFAULT 0,
    version    bigint      NOT NULL DEFAULT 0,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (namespace, key)
);

-- Журнал идемпотентности команд и шагов саги: payload_hash защищает от
-- повторного использования idempotency_key с другим телом команды.
CREATE TABLE IF NOT EXISTS counter_commands (
    idempotency_key text PRIMARY KEY,
    payload_hash    text        NOT NULL,
    payload         jsonb       NOT NULL,
    response        jsonb,
    created_at      timestamptz NOT NULL DEFAULT now(),
    completed_at    timestamptz
);

CREATE INDEX IF NOT EXISTS counter_commands_created_idx
    ON counter_commands (created_at);
