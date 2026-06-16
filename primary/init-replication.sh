#!/bin/bash
set -e

cat >> "$PGDATA/pg_hba.conf" <<'EOF'

host    replication     all     0.0.0.0/0       trust
host    all             all     0.0.0.0/0       scram-sha-256
EOF

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-'EOSQL'
  SELECT pg_create_physical_replication_slot('standby_slot');
EOSQL
