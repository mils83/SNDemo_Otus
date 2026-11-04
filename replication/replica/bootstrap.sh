#!/bin/bash
set -e
if [ ! -s "$PGDATA/PG_VERSION" ]; then
  until pg_isready -h "$MASTER_HOST" -U postgres -q; do sleep 1; done
  pg_basebackup -R -X stream -P -v -U replicator -D "$PGDATA" -h "$MASTER_HOST"
  # -R записал primary_conninfo БЕЗ application_name; последняя запись в .auto.conf выигрывает:
  sed -i "s|primary_conninfo = .*|primary_conninfo = 'host=$MASTER_HOST user=replicator application_name=$APPLICATION_NAME password=replicator'|" "$PGDATA/postgresql.auto.conf"
fi
exec /usr/local/bin/docker-entrypoint.sh postgres
