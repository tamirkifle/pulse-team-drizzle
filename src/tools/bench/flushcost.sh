#!/bin/bash
# REL-07: what the sinks' flush interval costs TimescaleDB as the number of sink
# subtasks grows, past the one subtask the laptop's job runs.
#
#   COMPOSE_PROJECT_NAME=pulse-bench docker compose up -d --wait timescaledb
#   src/tools/bench/flushcost.sh [seconds per point, default 60]
#   WRITERS="12 48" src/tools/bench/flushcost.sh   # only some points
#
# Run it with only TimescaleDB up, so nothing else writes. Each point stands for W
# sink subtasks, each storing soak-200's rate (167 rows/s) in commits of the size a
# flush interval gives: 200 ms = 33 rows per commit, 5 commits/s; 50 ms = 8 rows,
# 20 commits/s. Rows go one INSERT each, sent in one round trip per commit (pgbench
# pipeline mode, as the JDBC batch does), into a scratch copy of telemetry that is
# dropped at the end. Prints one TSV line per point and writes it to results/.
set -eu
cd "$(dirname "$0")/../../.."
SECS=${1:-60}
RATE=167                      # rows/s per subtask: soak-200 stored (REL-06-soak)
OUT=src/tools/bench/results/$(date -u +%Y-%m-%dT%H%M)_flushcost.tsv
DB=(docker compose exec -T timescaledb)
sql() { "${DB[@]}" psql -U pulse -d pulse -tAq -v ON_ERROR_STOP=1 -c "$1"; }

sql "DROP TABLE IF EXISTS flushcost; DROP SEQUENCE IF EXISTS flushcost_seq;
     CREATE TABLE flushcost (LIKE telemetry INCLUDING ALL);
     SELECT create_hypertable('flushcost', by_range('ts', INTERVAL '1 hour'));
     CREATE SEQUENCE flushcost_seq;" >/dev/null
trap 'sql "DROP TABLE IF EXISTS flushcost; DROP SEQUENCE IF EXISTS flushcost_seq;" >/dev/null' EXIT

script() {   # one transaction: $1 single-row INSERTs in one pipeline
  echo '\startpipeline'
  echo 'BEGIN;'
  for _ in $(seq "$1"); do
    echo "INSERT INTO flushcost (source_id, run_id, device_id, seq, ts, heart_rate_bpm, spo2_pct, steps_cumulative, skin_temp_c, battery_pct, activity, is_late, origin, ingested_at, validated_at) VALUES ('flushcost', 'fc', 'w-' || :client_id, nextval('flushcost_seq'), now(), 72, 98, 100, 35.2, 90, 'rest', false, 'live', now(), now()) ON CONFLICT (source_id, run_id, device_id, seq, ts) DO NOTHING;"
  done
  echo 'COMMIT;'
  echo '\endpipeline'
}
counters() { sql "SELECT d.xact_commit, w.wal_sync, w.wal_bytes FROM pg_stat_database d, pg_stat_wal w WHERE d.datname = 'pulse'"; }

printf 'writers\tflush_ms\trows_per_commit\tcommits_per_s\trows_per_s\tlatency_ms\tdb_cpu_pct\twal_syncs_per_s\twal_kib_per_s\n' | tee "$OUT"
for W in ${WRITERS:-1 3 12 48}; do
  for FLUSH in 200 50; do
    K=$(( (RATE * FLUSH + 500) / 1000 ))
    TPS=$(( W * 1000 / FLUSH ))
    script "$K" | "${DB[@]}" sh -c 'cat > /tmp/flushcost.sql'
    read -r c0 s0 b0 <<<"$(counters | tr '|' ' ')"
    ( while :; do docker stats --no-stream --format '{{.CPUPerc}}' pulse-timescaledb; done ) > /tmp/flushcost-cpu.$$ &
    CPU_PID=$!
    restarts0=$(docker inspect -f '{{.RestartCount}}' pulse-timescaledb)
    PGB=$("${DB[@]}" pgbench -U pulse -d pulse -n -M prepared -c "$W" -j $(( W < 8 ? W : 8 )) \
          -R "$TPS" -T "$SECS" -f /tmp/flushcost.sql 2>&1) || {
      kill "$CPU_PID" 2>/dev/null; wait "$CPU_PID" 2>/dev/null; rm -f /tmp/flushcost-cpu.$$
      state=$(docker inspect -f 'oom_killed={{.State.OOMKilled}} restarts={{.RestartCount}} status={{.State.Status}}' pulse-timescaledb)
      echo "  W=$W FLUSH=$FLUSH failed (TimescaleDB $state, restarts before $restarts0):" >&2
      tail -5 <<<"$PGB" >&2
      printf '%s\t%s\t%s\tfailed\t\t\t\t\t\n' "$W" "$FLUSH" "$K" | tee -a "$OUT"
      "${DB[@]}" pg_isready -q -t 60 -U pulse || sleep 30
      continue
    }
    kill "$CPU_PID"; wait "$CPU_PID" 2>/dev/null || true
    read -r c1 s1 b1 <<<"$(counters | tr '|' ' ')"
    tps=$(sed -n 's/^tps = \([0-9.]*\).*/\1/p' <<<"$PGB")
    lat=$(sed -n 's/^latency average = \([0-9.]*\) ms/\1/p' <<<"$PGB")
    cpu=$(tr -d '%' < /tmp/flushcost-cpu.$$ | awk 'NF { s += $1; n++ } END { if (n) printf "%.1f", s / n }')
    rm -f /tmp/flushcost-cpu.$$
    printf '%s\t%s\t%s\t%s\t%.0f\t%s\t%s\t%.1f\t%.1f\n' "$W" "$FLUSH" "$K" "$tps" \
      "$(echo "$tps * $K" | bc)" "$lat" "$cpu" \
      "$(echo "($s1 - $s0) / $SECS" | bc -l)" "$(echo "($b1 - $b0) / 1024 / $SECS" | bc -l)" | tee -a "$OUT"
  done
done
echo "results: $OUT"
