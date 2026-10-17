#!/bin/bash
# Applies the Storage & Serving schema (STO-01) from /pulse-init, in file-name order.
#
# Mounted as one file into /docker-entrypoint-initdb.d, next to the image's own
# 000_install_timescaledb.sh and 001_timescaledb_tune.sh. Mounting the schema folder
# over that directory would hide those two scripts, so the extension would never
# be created.
#
# Postgres runs init scripts only on the first start with an empty data volume.
# After changing the schema, run `make clean && make up` to apply it again.
set -euo pipefail
shopt -s nullglob

for f in /pulse-init/*.sql; do
  echo "pulse: applying $f"
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" -f "$f"
done
