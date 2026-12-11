#!/bin/bash
set -e
if [ ! -s "$PGDATA/PG_VERSION" ]; then
  # Ждём мастер не бесконечно: 120 попыток по 1 с, затем падаем с понятным
  # сообщением (иначе контейнер висит в until-цикле без диагностики).
  ready=0
  for _ in $(seq 1 120); do
    if pg_isready -h "$MASTER_HOST" -U postgres -q; then
      ready=1
      break
    fi
    sleep 1
  done
  if [ "$ready" -ne 1 ]; then
    echo "bootstrap: $MASTER_HOST не готов за 120 с — выходим" >&2
    exit 1
  fi
  pg_basebackup -R -X stream -P -v -U replicator -D "$PGDATA" -h "$MASTER_HOST"
  sed -i "s|primary_conninfo = .*|primary_conninfo = 'host=$MASTER_HOST user=replicator application_name=$APPLICATION_NAME password=replicator'|" "$PGDATA/postgresql.auto.conf"
fi
exec /usr/local/bin/docker-entrypoint.sh postgres
