#!/bin/bash
# Applies the Storage & Serving schema (STO-01) from /pulse-init, in file-name order.
#
# Mounted as one file into /docker-entrypoint-initdb.d, next to the image's own
# 000_install_timescaledb.sh and 001_timescaledb_tune.sh. Mounting the schema folder
# over that directory would hide those two scripts, so the extension would never
# be created.
#
# Postgres runs init scripts only on the first start with an empty data volume.
# After changing the schema, run `make db-reset` to apply it again. It drops only
# this database's volume; Kafka's data stays.
#
# The last step writes pulse_meta.init_done, and the Compose healthcheck needs that
# row. If a file fails, the script stops before it, so the database stays unhealthy
# instead of coming back healthy with a partial schema after a restart.
set -euo pipefail
shopt -s nullglob

for f in /pulse-init/*.sql; do
  echo "pulse: applying $f"
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" -f "$f"
done

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<'SQL'
CREATE SCHEMA IF NOT EXISTS pulse_meta;
CREATE TABLE IF NOT EXISTS pulse_meta.init_done (done_at timestamptz NOT NULL DEFAULT now());
INSERT INTO pulse_meta.init_done DEFAULT VALUES;
SQL
echo "pulse: schema applied"
