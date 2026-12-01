-- ----------------------------------------------------------------------------
-- ДЗ «Лента постов от друзей»: идемпотентная миграция для СУЩЕСТВУЮЩЕЙ БД
-- (init.sql применяется только к свежему volume PostgreSQL).
--
--   docker compose exec -T db psql -U postgres -d social_network < scripts/feed_schema.sql
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS friends (
    user_id   INTEGER NOT NULL REFERENCES users(id),
    friend_id INTEGER NOT NULL REFERENCES users(id),
    PRIMARY KEY (user_id, friend_id),
    CHECK (user_id <> friend_id)
);

CREATE TABLE IF NOT EXISTS posts (
    id             UUID PRIMARY KEY,
    author_user_id INTEGER NOT NULL REFERENCES users(id),
    text           TEXT NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    seq            BIGSERIAL
);
CREATE INDEX IF NOT EXISTS idx_posts_author_seq ON posts (author_user_id, seq DESC);