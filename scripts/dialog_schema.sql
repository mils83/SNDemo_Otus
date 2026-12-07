-- ----------------------------------------------------------------------------
-- ДЗ «Масштабируемая подсистема диалогов»: схема Citus (идемпотентная).
-- Применяется к координатору: на свежем volume автоматически (mount вторым
-- init-скриптом), для существующего volume — вручную через psql.
-- В init.sql основного (ванильного) стека НЕ добавляется: ванильный
-- PostgreSQL расширения citus не имеет.
-- ----------------------------------------------------------------------------

CREATE EXTENSION IF NOT EXISTS citus;

-- Регистрация воркеров. На свежем volume они уже подняты (depends_on
-- coordinator ждёт их healthy); проверка pg_dist_node делает скрипт
-- идемпотентным при ручном применении.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_dist_node WHERE nodename = 'worker1') THEN
        PERFORM citus_add_node('worker1', 5432);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_dist_node WHERE nodename = 'worker2') THEN
        PERFORM citus_add_node('worker2', 5432);
    END IF;
END
$$;

-- ----------------------------------------------------------------------------
-- messages — распределённая таблица сообщений.
-- Ключ шардирования dialog_id = '<min(a,b)>:<max(a,b)>' (вычисляется в
-- приложении): одинаков для обоих направлений диалога, поэтому и send,
-- и list — single-shard router-запросы. Записи сверхактивного пользователя
-- («эффект Леди Гаги») расходятся по всем его диалогам, т.е. по всем шардам.
-- PK включает ключ распределения — требование Citus к unique-ограничениям.
-- id (BIGSERIAL, sequence на координаторе) — монотонный порядок внутри диалога.
-- FK на users НЕТ: Citus не поддерживает FK из распределённой таблицы
-- в локальную; существование получателя проверяется в обработчике SELECT'ом.
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS messages (
    dialog_id    TEXT        NOT NULL,
    id           BIGSERIAL,
    sender_id    INTEGER     NOT NULL,
    recipient_id INTEGER     NOT NULL,
    text         TEXT        NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (dialog_id, id)
);

-- 8 шардов вместо дефолтных 32: наглядно для демонстрации решардинга
-- (2 воркера x 4 шарда -> при добавлении третьего rebalancer выравнивает 3/3/2).
SET citus.shard_count = 8;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_dist_partition WHERE logicalrelid = 'messages'::regclass
    ) THEN
        PERFORM create_distributed_table('messages', 'dialog_id');
    END IF;
END
$$;