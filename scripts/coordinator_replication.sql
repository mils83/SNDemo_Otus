CREATE ROLE replicator WITH LOGIN REPLICATION PASSWORD 'replicator';

-- Официальный postgres-entrypoint при POSTGRES_HOST_AUTH_METHOD добавляет в
-- pg_hba.conf только строку "host all all all trust", а ключевое слово ALL не
-- совпадает с базой "replication" (см. комментарий в самом pg_hba.conf) — для
-- физической репликации нужна отдельная строка. Добавляем её на этапе
-- инициализации: скрипты выполняются до старта основного сервера, так что
-- правило читается при финальном запуске. Файл pg_hba.conf входит в
-- pg_basebackup, поэтому правило будет и на репликах (нужно для фейловера).
\! echo 'host    replication     replicator      0.0.0.0/0               trust' >> "${PGDATA}/pg_hba.conf"
