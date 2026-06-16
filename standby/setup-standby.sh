#!/bin/bash
set -e

PGDATA=/var/lib/postgresql/data

if [ ! -s "$PGDATA/PG_VERSION" ]; then
  until pg_isready -h primary -p 5432 -U postgres -q; do sleep 1; done

  rm -rf "${PGDATA:?}/"* 2>/dev/null || true
  chown postgres:postgres "$PGDATA"
  gosu postgres pg_basebackup \
      -h primary -p 5432 -U postgres \
      -D "$PGDATA" -Fp -Xs -P -R \
      -S standby_slot
fi

chown -R postgres:postgres "$PGDATA"
chmod 700 "$PGDATA"

exec gosu postgres postgres \
  -c hot_standby=on \
  -c "listen_addresses=*" \
  -c "recovery_min_apply_delay=50ms"
