CREATE TABLE IF NOT EXISTS users (
    id SERIAL PRIMARY KEY,
    username VARCHAR(50) UNIQUE NOT NULL,
    password_hash VARCHAR(255) NOT NULL,
    first_name VARCHAR(100) NOT NULL,
    last_name VARCHAR(100) NOT NULL,
    birth_date DATE NOT NULL,
    gender VARCHAR(10) NOT NULL,
    interests TEXT,
    city VARCHAR(100)
);
-- Индексы не создаем согласно требованиям ДЗ (урок 1).

-- ----------------------------------------------------------------------------
-- ДЗ №6 «Производительность индексов»: индекс для поиска анкет по префиксу
-- имени и фамилии (метод /user/search). В базовом скелете остаётся
-- закомментированным; для нагрузочных экспериментов применяется отдельным
-- скриптом scripts/create_indexes.sql.
--
-- Составной btree + varchar_pattern_ops:
--   * обе колонки условия поиска в одном индексе — второй столбец фильтрует
--     прямо в индексе, без обращения к heap;
--   * varchar_pattern_ops обязателен в не-C локали: без него планировщик не
--     умеет использовать btree для LIKE 'префикс%';
--   * CONCURRENTLY — построение доступно на живой таблице.
-- ----------------------------------------------------------------------------
-- CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_users_first_name_last_name_pattern
--     ON users (first_name varchar_pattern_ops, last_name varchar_pattern_ops);
-- ANALYZE users;

-- ----------------------------------------------------------------------------
-- ДЗ №9 «Репликация»: таблица для smoke-теста записи (/perf/write).
-- Пишется только на мастер; через streaming-репликацию строка доезжает до
-- реплик (проверка: SELECT count(*) FROM write_test на social_replica1).
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS write_test (
    id BIGSERIAL PRIMARY KEY,
    payload TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ----------------------------------------------------------------------------
-- ДЗ «Лента постов от друзей»: друзья и посты.
-- Дружба симметричная и хранится ДВУМЯ строками (A->B и B->A): запрос
-- «мои друзья» и fan-out ленты — один проход по первичному ключу.
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS friends (
    user_id   INTEGER NOT NULL REFERENCES users(id),
    friend_id INTEGER NOT NULL REFERENCES users(id),
    PRIMARY KEY (user_id, friend_id),
    CHECK (user_id <> friend_id)
);

-- ----------------------------------------------------------------------------
-- posts.id — UUID (строковый id по спецификации Otus), seq — монотонный
-- BIGSERIAL для порядка сортировки в ленте (score в Redis ZSET).
-- Индекс (author_user_id, seq DESC) обслуживает перестройку ленты и
-- backfill последних 1000 постов автора.
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS posts (
    id             UUID PRIMARY KEY,
    author_user_id INTEGER NOT NULL REFERENCES users(id),
    text           TEXT NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    seq            BIGSERIAL
);
CREATE INDEX IF NOT EXISTS idx_posts_author_seq ON posts (author_user_id, seq DESC);
