#!/usr/bin/env bash
#
# 1-2. pg_last_wal_replay_lsn() обеих реплик (пустой вывод -> 0/0)
# 3.   Сравнение LSN (X/Y): сначала X, при равенстве Y (hex; без арифметики,
#      чтобы не упереться в знаковый 64-битный лимит bash); ничья -> social_replica1
# 4.   pg_promote(wait_seconds := 60) на выбранном узле, ждём t
# 5.   Цикл до pg_is_in_recovery() = f (таймаут 30 c, шаг 1 c, статус в stdout)
# 6.   wal_keep_size = 1GB + pg_reload_conf() на новом мастере
# 7.   Финальные строки stdout: PROMOTED=<container>, MASTER_PORT=<5433|5434>

set -euo pipefail

die() {
    echo "ERROR: $*" >&2
    exit 1
}

# psql -Atc: одна строка вида X/Y; пусто -> 0/0
get_replay_lsn() {
    local container="$1"
    local out
    out=$(docker exec "$container" psql -U postgres -d social_network -Atc 'SELECT pg_last_wal_replay_lsn();' 2>/dev/null || true)
    out=$(printf '%s' "$out" | tr -d '[:space:]')
    if [[ -z "$out" ]]; then
        out='0/0'
    fi
    printf '%s' "$out"
}

# Шаги 1-2 — позиции воспроизведения WAL на обеих репликах
lsn1=$(get_replay_lsn 'social_replica1')
lsn2=$(get_replay_lsn 'social_replica2')
echo "social_replica1: pg_last_wal_replay_lsn = $lsn1"
echo "social_replica2: pg_last_wal_replay_lsn = $lsn2"

# Шаг 3 — числовое сравнение; ничья -> social_replica1.
# Сравниваем поля LSN по отдельности: сначала X, при равенстве Y.
# Это аналог (X*2^32 + Y) без переполнения знакового int64 в bash.
high1=${lsn1%%/*}; low1=${lsn1##*/}
high2=${lsn2%%/*}; low2=${lsn2##*/}
target='social_replica1'
port='5433'
if (( 16#$high1 == 16#$high2 )); then
    if (( 16#$low2 > 16#$low1 )); then
        target='social_replica2'
        port='5434'
    fi
elif (( 16#$high2 > 16#$high1 )); then
    target='social_replica2'
    port='5434'
fi
echo "promotion target: $target ($lsn1 vs $lsn2)"

# Шаг 4 — промоушен выбранного узла (ожидаем t)
p=$(docker exec "$target" psql -U postgres -d social_network -Atc 'SELECT pg_promote(wait_seconds := 60);')
p=$(printf '%s' "$p" | tr -d '[:space:]')
echo "pg_promote -> $p"
if [[ "$p" != 't' ]]; then
    die "pg_promote did not return t (got: '$p')"
fi

# Шаг 5 — ждём выхода из recovery (таймаут 30 c, шаг 1 c)
in_recovery=''
for (( i = 0; i < 30; i++ )); do
    in_recovery=$(docker exec "$target" psql -U postgres -d social_network -Atc 'SELECT pg_is_in_recovery();')
    in_recovery=$(printf '%s' "$in_recovery" | tr -d '[:space:]')
    echo "[$(date +%H:%M:%S)] pg_is_in_recovery = $in_recovery"
    if [[ "$in_recovery" == 'f' ]]; then
        break
    fi
    sleep 1
done
if [[ "$in_recovery" != 'f' ]]; then
    die "$target still in recovery after 30 s"
fi

# Шаг 6 — wal_keep_size на новом мастере (SQL через stdin)
printf '%s\n' \
    "ALTER SYSTEM SET wal_keep_size = '1GB';" \
    'SELECT pg_reload_conf();' \
    | docker exec -i "$target" psql -U postgres -d social_network

# Шаг 7 — итог
echo "PROMOTED=$target"
echo "MASTER_PORT=$port"
