#!/usr/bin/env bash
# PRC-06 engine comparison (#20), three engines (ENGINES):
#   flink-pipeline  the Flink job as the pipeline runs it (thin_slice.py into telemetry,
#                   telemetry_1m computes the minute)
#   spark-slice     the slice on Spark (spark_slice.py into telemetry_spark,
#                   telemetry_spark_1m computes the minute)
#   flink-slice     the slice on Flink, with only the work spark-slice does
#                   (flink_slice.py into telemetry_flink, telemetry_flink_1m computes it)
# The method was agreed on #20 and is decision row L-comparison-late.
#
#   COMPOSE_PROJECT_NAME=pulse-bench make comparison-bench    all three engines, 3 runs of each test
#   ... ENGINES="spark-slice flink-slice" make comparison-bench a subset
#   ... RUNS=1 MEASURE_S=60 BACKLOG_S=60 make comparison-bench a quick check
#
# It runs in a compose project of its own and starts it from empty volumes (down -v,
# then up --build), so it refuses the default project, which holds the team's data;
# bring the default stack down first (`docker compose down`). It starts and stops
# Spark and the Flink TaskManager itself. Only one engine runs at a time (risk R5).
#
# Delay (per engine, RUNS times): the other engine is stopped, this one has caught
#   up, a fresh run starts (POST /reset, `pulsectl run start`), WARMUP_S passes, and
#   for MEASURE_S every stored row of the run gives stored_at - validated_at (the
#   store stage in the metrics contract). p50, p95 and max, with CPU and memory from
#   `docker stats` over the same window.
# Throughput (RUNS times): both engines stop, a fresh run builds a backlog for
#   BACKLOG_S, and the valid-events end offsets at its start are kept. The Flink
#   pipeline starts and reads it; then it stops and the Spark slice starts from those
#   same offsets, so both read the same input. The Flink slice reads a backlog of its
#   own, built the same way, from the offsets at its start (tput_slice).
#   Throughput = rows of the backlog stored per second over the middle 80 % of them
#   (by stored_at), so start-up and the tail do not count.
#   Spark reads at most SPARK_MAX_OFFSETS offsets per micro-batch here; without a cap
#   the whole backlog is one batch, as the spike found. Elsewhere Spark gets the
#   compose default (10,000, REL-05), which a caught-up Spark at soak-200 never reaches.
# Correctness: the Flink pipeline and a slice run and catch up, both aggregates are
#   refreshed over the runs (a backlog stored in seconds can leave a minute
#   half-refreshed), and telemetry_1m must match telemetry_spark_1m (the Spark slice's
#   runs) and telemetry_flink_1m (the Flink slice's runs) row for row.
#
# On any exit, also an error or Ctrl-C, it stops Spark and the Flink slice, drops
# their tables and aggregates, and brings the Flink TaskManager and the job back (#20).
#
# Results go to src/processing/comparison/results/<UTC time>/: latency.tsv,
# tput.tsv, correctness.tsv, the raw `docker stats` samples, and meta.txt.
set -euo pipefail
export MSYS_NO_PATHCONV=1            # Git Bash: keep container paths as they are

cd "$(dirname "$0")/../../.."
COMPOSE=${COMPOSE:-docker compose}
PROFILE=${PROFILE:-soak-200}
RUNS=${RUNS:-3}
WARMUP_S=${WARMUP_S:-60}
MEASURE_S=${MEASURE_S:-600}
BACKLOG_S=${BACKLOG_S:-900}
SPARK_MAX_OFFSETS=${SPARK_MAX_OFFSETS:-10000}
TESTS=${TESTS:-latency tput correctness}   # a subset, e.g. TESTS=tput, for a check
ENGINES=${ENGINES:-flink-pipeline spark-slice flink-slice}   # names in the header; a subset runs only those
FLINK_JOB_NAME=prc-02-thin-slice
SLICE_JOB_NAME=prc-06-flink-slice
FLINK_URL=http://localhost:${FLINK_UI_PORT:-8082}
EMULATOR_URL=http://localhost:${EMULATOR_CONTROL_PORT:-9001}
OUT=src/processing/comparison/results/$(date -u +%Y-%m-%dT%H%M)
CONTAINERS="pulse-flink-taskmanager pulse-flink-jobmanager pulse-spark pulse-timescaledb"
SAMPLER=

log() { printf '%s  %s\n' "$(date +%T)" "$*" >&2; }
die() { log "ERROR: $*"; exit 1; }

psql() {   # one query, rows as a|b|c
  $COMPOSE exec -T timescaledb psql -U pulse -d pulse -tA -F'|' -v ON_ERROR_STOP=1 -c "$1"
}
db_now() { psql "SELECT clock_timestamp()"; }   # Postgres time: stored_at is Postgres time too

wait_until() {   # wait_until <what> <timeout s> <command...>
  local what=$1 timeout=$2; shift 2
  local t0=$SECONDS
  until "$@"; do
    (( SECONDS - t0 < timeout )) || die "timed out after ${timeout} s waiting for $what"
    sleep 2
  done
}

# ------------------------------------------------------------------ engines
job_state() {    # job_state [name]: state of the live job of that name (the pipeline's by default), empty if none
  curl -fsS "$FLINK_URL/jobs/overview" 2>/dev/null | tr '{' '\n' \
    | grep "\"name\":\"${1:-$FLINK_JOB_NAME}\"" | grep -o '"state":"[A-Z]*"' | cut -d'"' -f4 \
    | grep -vE 'CANCELED|FINISHED|FAILED' | head -1 || true
}
job_running() { [ "$(job_state)" = RUNNING ]; }
job_ids() {      # job_ids <name>: ids of its jobs that are not finished
  curl -fsS "$FLINK_URL/jobs/overview" 2>/dev/null | tr '{' '\n' | grep "\"name\":\"$1\"" \
    | grep -vE '"state":"(CANCELED|FINISHED|FAILED)"' | grep -o '"jid":"[0-9a-f]*"' | cut -d'"' -f4 || true
}
job_cancel() {   # job_cancel <name>: cancel every live job of that name and wait until it is gone
  local id
  for id in $(job_ids "$1"); do
    log "cancelling Flink job $1 ($id)"
    curl -fsS -X PATCH "$FLINK_URL/jobs/$id?mode=cancel" >/dev/null || true
  done
  wait_until "$1 to be cancelled" 120 no_job "$1"
}
no_job() { [ -z "$(job_ids "$1")" ]; }

flink_stop() { log "stopping the Flink TaskManager"; $COMPOSE stop flink-taskmanager >/dev/null 2>&1; }
flink_start() {
  log "starting the Flink TaskManager"
  $COMPOSE start flink-taskmanager >/dev/null 2>&1
  local t0=$SECONDS
  until job_running; do
    if (( SECONDS - t0 > 180 )); then
      log "the job did not come back: resubmitting it with flink-job"
      $COMPOSE up -d --no-deps flink-job >/dev/null 2>&1
      wait_until "the Flink job to run" 180 job_running
      break
    fi
    sleep 2
  done
}

# The Flink slice (flink_slice.py) replaces the pipeline job on the TaskManager while
# it is measured: the pipeline job is cancelled, and pipeline_back resubmits it, so it
# resumes from its committed offsets and stores every run it missed.
slice_running() { [ "$(job_state "$SLICE_JOB_NAME")" = RUNNING ]; }
slice_start() {  # slice_start <committed | startingOffsets JSON>
  spark_stop; job_cancel "$FLINK_JOB_NAME"; job_cancel "$SLICE_JOB_NAME"
  $COMPOSE start flink-taskmanager >/dev/null 2>&1
  log "submitting the Flink slice (offsets $1)"
  START_OFFSETS=$1 $COMPOSE --profile tools run --rm -T -e START_OFFSETS flink-client \
      run -m flink-jobmanager:8081 -d -py /opt/pulse/processing/comparison/flink_slice.py >/dev/null 2>&1 \
    || die "the Flink slice did not submit"
  wait_until "the Flink slice to run" 180 slice_running
}
pipeline_back() {  # cancel the slice, bring the pipeline job back
  job_cancel "$SLICE_JOB_NAME"
  pipeline_submit
}
# The pipeline job back to RUNNING from any state the tests leave: the slice in its
# place (or the job cancelled for it) needs a resubmit; a stopped TaskManager needs
# only a start, and the job resumes from its checkpoint.
pipeline_up() {
  if [ -n "$(job_ids "$SLICE_JOB_NAME")" ] || [ -z "$(job_ids "$FLINK_JOB_NAME")" ]; then
    pipeline_back
  else
    job_running || flink_start
  fi
}
pipeline_submit() {  # bring the pipeline job back; a running slice keeps running (2 slots)
  $COMPOSE start flink-taskmanager >/dev/null 2>&1
  log "resubmitting the pipeline job (flink-job; it skips the submit if the job is live)"
  $COMPOSE up -d --no-deps --force-recreate flink-job >/dev/null 2>&1
  wait_until "the Flink job to run" 300 job_running
}

spark_running() { [ -n "$($COMPOSE --profile comparison ps -q --status running spark 2>/dev/null)" ]; }
spark_stop() { $COMPOSE --profile comparison stop spark >/dev/null 2>&1 || true; }
spark_fresh() { $COMPOSE --profile comparison rm -sf spark >/dev/null 2>&1 || true; }  # drops its checkpoint
spark_start() {  # spark_start <startingOffsets> <maxOffsetsPerTrigger, or empty for the compose default>
  log "starting Spark (offsets $1, at most ${2:-the compose default} per batch)"
  SPARK_STARTING_OFFSETS=$1 MAX_OFFSETS_PER_TRIGGER=$2 \
    $COMPOSE --profile comparison up -d --wait --no-deps spark >/dev/null 2>&1 \
    || die "Spark did not start (docker logs pulse-spark)"
}
# A stopped Spark is started again as it is: `up` with other settings would recreate
# the container, and its checkpoint (in the container) with it, so Spark would start
# from the latest offset and miss what was sent while it was stopped.
spark_resume() {
  [ -n "$($COMPOSE --profile comparison ps -aq spark 2>/dev/null)" ] || return 1
  log "resuming Spark (its checkpoint and settings kept)"
  $COMPOSE --profile comparison start --wait spark >/dev/null 2>&1 \
    || die "Spark did not resume (docker logs pulse-spark)"
}
spark_up() { spark_running || spark_resume || spark_start latest ""; }

caught_up() {    # caught_up <table>: its newest event is under 5 s old
  local age
  age=$(psql "SELECT coalesce(extract(epoch FROM clock_timestamp() - max(ts)), 1e9)::int FROM $1" 2>/dev/null) || return 1
  [ "${age:-1000000000}" -lt 5 ]
}

settled() {      # settled <table>: rows were stored in the last 30 s, none over 10 s late
  # caught_up passes as soon as one partition is current. A partition still behind
  # stores rows minutes late, so this waits until all 3 are current.
  [ "$(psql "SELECT count(*) > 0 AND max(stored_at - validated_at) < interval '10 s'
              FROM $1 WHERE stored_at > clock_timestamp() - interval '30 s'")" = t ] 2>/dev/null
}

drop_spark_tables() {
  psql "DROP MATERIALIZED VIEW IF EXISTS telemetry_spark_1m" >/dev/null
  psql "DROP TABLE IF EXISTS telemetry_spark" >/dev/null
}
# The Flink slice's tables: Spark's, renamed. Run from stdin, one statement at a time,
# as a continuous aggregate cannot be made inside a transaction.
create_slice_tables() {
  sed 's/telemetry_spark/telemetry_flink/g' src/processing/comparison/spark_tables.sql \
    | $COMPOSE exec -T timescaledb psql -U pulse -d pulse -q -v ON_ERROR_STOP=1 -f - >/dev/null
}
drop_slice_tables() {
  psql "DROP MATERIALIZED VIEW IF EXISTS telemetry_flink_1m" >/dev/null
  psql "DROP TABLE IF EXISTS telemetry_flink" >/dev/null
}

# ------------------------------------------------------------------ runs and samples
start_run() {    # prints the new run_id
  curl -fsS -X POST "$EMULATOR_URL/reset" >/dev/null || die "emulator /reset failed"
  local out
  out=$($COMPOSE run --rm -T pulsectl run start --profile "$PROFILE") || die "pulsectl run start failed"
  printf '%s\n' "$out" | tail -1 | tr -d '\r'
}

sample_start() { # sample_start <file>: docker stats every ~2 s in the background, running containers only
  ( set +e
    while :; do
      running=$(docker ps --format '{{.Names}}' | grep -xF -f <(printf '%s\n' $CONTAINERS))
      [ -n "$running" ] && docker stats --no-stream --format '{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}' $running 2>/dev/null
      sleep 1
    done ) >"$1" &
  SAMPLER=$!
}
sample_stop() {
  if [ -n "$SAMPLER" ]; then
    kill "$SAMPLER" 2>/dev/null || true
    wait "$SAMPLER" 2>/dev/null || true      # 143: the sampler was killed, as meant
  fi
  SAMPLER=
  return 0
}
sample_summary() {  # name avg_cpu_% peak_mem_MiB per running container
  awk -F'|' '{
      cpu = $2; sub(/%/, "", cpu)
      split($3, m, " / "); v = m[1] + 0
      if (m[1] ~ /GiB/) v *= 1024; else if (m[1] ~ /KiB/) v /= 1024; else if (m[1] ~ /[0-9]B$/ && m[1] !~ /iB/) v /= 1048576
      n[$1]++; c[$1] += cpu; if (v > p[$1]) p[$1] = v
    } END { for (k in n) printf "%s:%.0f%%/%.0fMiB ", k, c[k] / n[k], p[k] }' "$1"
}

end_offsets() {  # valid-events end offsets as Spark's startingOffsets JSON
  $COMPOSE exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 \
      --topic valid-events --time -1 | tr -d '\r' \
    | awk -F: 'BEGIN { printf "{\"valid-events\":{" } { printf "%s\"%s\":%s", (NR > 1 ? "," : ""), $2, $3 } END { print "}}" }'
}

# ------------------------------------------------------------------ tests
latency() {      # latency <engine> <n>
  local engine=$1 n=$2 table run t1 t2 stats
  case $engine in
    flink-pipeline) table=telemetry; spark_stop; pipeline_up ;;
    flink-slice)    table=telemetry_flink; slice_running || slice_start committed ;;
    spark-slice)    table=telemetry_spark; job_cancel "$SLICE_JOB_NAME"; flink_stop
                    spark_up ;;   # resumes from its checkpoint
  esac
  wait_until "$engine to catch up" 1800 caught_up "$table"
  wait_until "$engine to settle" 1800 settled "$table"
  run=$(start_run); log "delay $engine $n: run $run, warming up ${WARMUP_S} s"
  sleep "$WARMUP_S"
  t1=$(db_now); sample_start "$OUT/stats-latency-$engine-$n.txt"
  sleep "$MEASURE_S"
  t2=$(db_now); sample_stop
  wait_until "$engine to store the window" 120 caught_up "$table"
  stats=$(psql "SELECT count(*),
        round(percentile_cont(0.5)  WITHIN GROUP (ORDER BY d)::numeric, 3),
        round(percentile_cont(0.95) WITHIN GROUP (ORDER BY d)::numeric, 3),
        round(max(d)::numeric, 3)
      FROM (SELECT extract(epoch FROM stored_at - validated_at) AS d FROM $table
            WHERE run_id = '$run' AND validated_at >= '$t1' AND validated_at < '$t2') x")
  IFS='|' read -r rows p50 p95 dmax <<<"$stats"
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$engine" "$n" "$run" "$rows" "$p50" "$p95" "$dmax" \
    "$(sample_summary "$OUT/stats-latency-$engine-$n.txt")" >>"$OUT/latency.tsv"
  # Minute by minute, to show the window was steady (a reader can check it settled).
  psql "SELECT '$engine', $n, date_trunc('minute', validated_at), count(*),
               round(percentile_cont(0.5)  WITHIN GROUP (ORDER BY d)::numeric, 3),
               round(percentile_cont(0.95) WITHIN GROUP (ORDER BY d)::numeric, 3)
        FROM (SELECT validated_at, extract(epoch FROM stored_at - validated_at) AS d FROM $table
              WHERE run_id = '$run' AND validated_at >= '$t1' AND validated_at < '$t2') x
        GROUP BY 3 ORDER BY 3" | tr '|' '\t' >>"$OUT/latency-by-minute.tsv"
  log "delay $engine $n: $rows rows, p50 ${p50} s, p95 ${p95} s, max ${dmax} s"
  if [ "$engine" = flink-slice ]; then SLICE_RUN_IDS="$SLICE_RUN_IDS,'$run'"; else RUN_IDS="$RUN_IDS,'$run'"; fi
}

backlog_rate() { # backlog_rate <table> <run> <backlog end>: rows, rows per second over the middle 80 %
  psql "WITH b AS (
          SELECT stored_at, row_number() OVER (ORDER BY stored_at) AS rn, count(*) OVER () AS n
          FROM $1 WHERE run_id = '$2' AND validated_at <= '$3')
        SELECT max(n), round(((max(rn) FILTER (WHERE rn = ceil(0.9 * n)) - max(rn) FILTER (WHERE rn = ceil(0.1 * n)))
               / nullif(extract(epoch FROM max(stored_at) FILTER (WHERE rn = ceil(0.9 * n))
                                         - max(stored_at) FILTER (WHERE rn = ceil(0.1 * n))), 0))::numeric, 0)
        FROM b"
}
read_backlog() { # read_backlog <table> <run> <backlog end>: the whole backlog is stored
  # Every device of the run has a row from after the backlog. A device stays on one
  # partition, so this holds only once all 3 partitions are past the backlog.
  [ "$(psql "SELECT count(DISTINCT device_id) FILTER (WHERE validated_at > '$3') = count(DISTINCT device_id)
                AND count(*) > 0 FROM $1 WHERE run_id = '$2'")" = t ] 2>/dev/null
}

tput() {         # tput <n>
  local n=$1 run offsets tb f s
  # The offsets are taken while Spark is still running and caught up, so a fresh
  # Spark from them misses nothing it had not stored (re-reading a few seconds is
  # absorbed by the upsert). Flink resumes from its own committed offsets, so it is
  # brought back first (the slice may have replaced it) and catches up before.
  pipeline_up
  wait_until "Flink to catch up" 1800 caught_up telemetry
  spark_up
  wait_until "Spark to catch up" 1800 caught_up telemetry_spark
  offsets=$(end_offsets)
  spark_stop; flink_stop
  run=$(start_run); log "throughput $n: run $run, building a ${BACKLOG_S} s backlog"
  sleep "$BACKLOG_S"
  tb=$(db_now)

  sample_start "$OUT/stats-tput-flink-pipeline-$n.txt"; flink_start
  wait_until "Flink to read the backlog" 3600 read_backlog telemetry "$run" "$tb"
  sample_stop; flink_stop
  f=$(backlog_rate telemetry "$run" "$tb")

  spark_fresh
  sample_start "$OUT/stats-tput-spark-slice-$n.txt"; spark_start "$offsets" "$SPARK_MAX_OFFSETS"
  wait_until "Spark to read the backlog" 3600 read_backlog telemetry_spark "$run" "$tb"
  sample_stop
  s=$(backlog_rate telemetry_spark "$run" "$tb")

  printf 'flink-pipeline\t%s\t%s\t%s\t%s\n' "$n" "$run" "${f//|/$'\t'}" "$(sample_summary "$OUT/stats-tput-flink-pipeline-$n.txt")" >>"$OUT/tput.tsv"
  printf 'spark-slice\t%s\t%s\t%s\t%s\n' "$n" "$run" "${s//|/$'\t'}" "$(sample_summary "$OUT/stats-tput-spark-slice-$n.txt")" >>"$OUT/tput.tsv"
  log "throughput $n: Flink pipeline ${f#*|} rows/s, Spark slice ${s#*|} rows/s (backlog ${f%%|*} / ${s%%|*} rows)"
  RUN_IDS="$RUN_IDS,'$run'"
}

tput_slice() {   # tput_slice <n>: the Flink slice reads a backlog, from the offsets at its start
  local n=$1 run offsets tb f
  # As for Spark: the offsets are taken while the slice runs and has caught up, so
  # restarting from them misses nothing of the runs before.
  slice_running || slice_start committed
  wait_until "the Flink slice to catch up" 1800 caught_up telemetry_flink
  offsets=$(end_offsets)
  spark_stop; job_cancel "$SLICE_JOB_NAME"; job_cancel "$FLINK_JOB_NAME"
  run=$(start_run); log "throughput flink-slice $n: run $run, building a ${BACKLOG_S} s backlog"
  sleep "$BACKLOG_S"
  tb=$(db_now)
  sample_start "$OUT/stats-tput-flink-slice-$n.txt"; slice_start "$offsets"
  wait_until "the Flink slice to read the backlog" 3600 read_backlog telemetry_flink "$run" "$tb"
  sample_stop
  f=$(backlog_rate telemetry_flink "$run" "$tb")
  printf 'flink-slice\t%s\t%s\t%s\t%s\n' "$n" "$run" "${f//|/$'\t'}" "$(sample_summary "$OUT/stats-tput-flink-slice-$n.txt")" >>"$OUT/tput.tsv"
  log "throughput flink-slice $n: ${f#*|} rows/s (backlog ${f%%|*} rows)"
  SLICE_RUN_IDS="$SLICE_RUN_IDS,'$run'"
}

correctness() {  # correctness <other aggregate> <its runs>: telemetry_1m against it, row for row
  local other=$1 runs=${2#,} lo
  [ -n "$runs" ] || return 0
  log "correctness: telemetry_1m against $other; the engines catch up, both aggregates refresh"
  # Nothing is measured here, so both sides run at once and neither misses the end of a run.
  if [ "$other" = telemetry_spark_1m ]; then
    pipeline_up
    spark_up
    wait_until "Spark to catch up" 3600 caught_up telemetry_spark
  else
    slice_running || slice_start committed
    job_running || pipeline_submit   # beside the slice (2 slots); pipeline_up would cancel it
    wait_until "the Flink slice to catch up" 3600 caught_up telemetry_flink
  fi
  # caught_up passes once one partition is current; a side still reading the others
  # would be compared with minutes it has not stored yet, so both sides must settle.
  wait_until "${other%_1m} to settle" 3600 settled "${other%_1m}"
  wait_until "Flink to catch up" 3600 caught_up telemetry
  wait_until "Flink to settle" 3600 settled telemetry
  lo=$(psql "SELECT min(ts) FROM telemetry WHERE run_id IN ($runs)")
  for agg in telemetry_1m "$other"; do
    psql "CALL refresh_continuous_aggregate('$agg', '$lo'::timestamptz - interval '1 minute',
                                            date_trunc('minute', now()) - interval '1 minute')" >/dev/null
  done
  psql "WITH f AS (SELECT * FROM telemetry_1m WHERE run_id IN ($runs) AND bucket < date_trunc('minute', now()) - interval '2 minutes'),
             s AS (SELECT * FROM $other WHERE run_id IN ($runs) AND bucket < date_trunc('minute', now()) - interval '2 minutes')
        SELECT coalesce(f.run_id, s.run_id), '$other',
               count(f.bucket), count(s.bucket),
               count(*) FILTER (WHERE f.bucket IS NULL OR s.bucket IS NULL),
               count(*) FILTER (WHERE f.samples <> s.samples OR f.min_heart_rate_bpm <> s.min_heart_rate_bpm
                                   OR f.max_heart_rate_bpm <> s.max_heart_rate_bpm
                                   OR abs(f.avg_heart_rate_bpm - s.avg_heart_rate_bpm) > 1e-9)
        FROM f FULL JOIN s USING (bucket, run_id, device_id, activity)
        GROUP BY 1 ORDER BY 1" | tr '|' '\t' >>"$OUT/correctness.tsv"
  log "correctness: $(awk -F'\t' '$2 == other {r += $3; o += $5; d += $6} END {printf "%d minute rows, %d on one side only, %d differ", r, o, d}' other="$other" "$OUT/correctness.tsv")"
}

cleanup() {
  local code=$?
  trap - EXIT INT TERM
  set +e                       # every step below must run, whatever fails
  (( code == 0 )) || log "exiting with code $code"
  sample_stop
  log "cleaning up: Spark and the Flink slice stopped, their tables dropped, the Flink job back"
  spark_stop; spark_fresh
  job_cancel "$SLICE_JOB_NAME"
  drop_spark_tables || log "could not drop the Spark tables: run make comparison-drop"
  drop_slice_tables || log "could not drop telemetry_flink and telemetry_flink_1m"
  job_running || pipeline_back || log "the Flink job is not RUNNING: run make up"
  exit "$code"
}

machine_block() {  # the machine as make bench records it (src/tools/bench/machine.py), read here
  local host cpus mem engine id emu
  host=$(hostname)
  cpus=$(docker info --format '{{.NCPU}}'); mem=$(docker info --format '{{.MemTotal}}')
  engine=$(docker version --format '{{.Server.Version}}')
  # machines.json: one machine per line; the id is the one whose host and Docker VM match
  id=$(grep -F "\"host\": \"$host\"" src/tools/bench/machines.json \
       | grep -F "\"docker_cpus\": $cpus," | grep -F "\"docker_mem_bytes\": $mem}" \
       | sed 's/.*"id": "\([^"]*\)".*/\1/' | head -1)
  # the committed file, as CI checks it (a Windows checkout has CRLF line ends)
  emu=$(git show HEAD:emulator/emulator.py | sha256sum | cut -c1-64)
  echo "${id:-unknown (not in src/tools/bench/machines.json)}; host $host; Docker engine $engine, VM $cpus CPU, $mem bytes; emulator sha256 $emu"
}
flush_ms() {      # the JDBC sinks' flush interval: the compose setting, else the jobs' default
  local v
  v=$($COMPOSE config 2>/dev/null | sed -n 's/^ *FLUSH_MS: *"\{0,1\}\([0-9]*\)"\{0,1\}$/\1/p' | head -1)
  echo "${v:-200 (not set in compose: the default in thin_slice.py)}"
}

# ------------------------------------------------------------------ main
has() { case " $2 " in *" $1 "*) return 0 ;; esac; return 1; }   # has <word> <list>
for engine in $ENGINES; do
  has "$engine" "flink-pipeline spark-slice flink-slice" \
    || die "unknown engine '$engine' in ENGINES: use flink-pipeline, spark-slice, flink-slice"
done

# Every comparison starts from empty volumes, as make bench --fresh does (REL-06): the
# same database size and Kafka backlog each time, and nothing to TRUNCATE. down -v
# deletes every volume of the compose project, so the default one, which holds the
# team's working data, is refused.
PROJECT=${COMPOSE_PROJECT_NAME:-pulse}
[ "$PROJECT" != pulse ] || die "bench.sh deletes every volume of its compose project, so it refuses the
  default one (the team's working data). Run it in a project of its own:
    docker compose down          # the default stack; its volumes stay
    COMPOSE_PROJECT_NAME=pulse-bench make comparison-bench
  The two projects share container names and ports, so only one runs at a time."
log "fresh stack in compose project $PROJECT: down -v (every volume of it), then up --build"
export BUILDX_NO_DEFAULT_ATTESTATIONS=1   # as the Makefile and make bench do (#71); without it the build can fail
$COMPOSE --profile comparison down -v >/dev/null 2>&1 || die "docker compose down -v failed"
up_log=$($COMPOSE up -d --build 2>&1) \
  || die "docker compose up failed (is the default stack down?):
$(printf '%s\n' "$up_log" | grep -v -E '^ *#|Built|Building' | tail -5)"
wait_until "the Flink job to run" 600 job_running

mkdir -p "$OUT"
printf 'engine\tn\trun\trows\tp50_s\tp95_s\tmax_s\tcpu/mem\n' >"$OUT/latency.tsv"
printf 'engine\tn\tminute\trows\tp50_s\tp95_s\n' >"$OUT/latency-by-minute.tsv"
printf 'engine\tn\trun\tbacklog_rows\trows_per_s\tcpu/mem\n' >"$OUT/tput.tsv"
printf 'run\tagainst\tpipeline_minutes\tother_minutes\tone_side_only\tdiffer\n' >"$OUT/correctness.tsv"
{
  echo "date        $(date -u +%FT%TZ)"
  echo "commit      $(git rev-parse --short HEAD) $(git diff --quiet || echo '(dirty)')"
  echo "profile     $PROFILE; runs $RUNS; warm-up ${WARMUP_S} s; window ${MEASURE_S} s; backlog ${BACKLOG_S} s; Spark max offsets ${SPARK_MAX_OFFSETS}"
  echo "machine     $(machine_block)"
  echo "project     $PROJECT, started fresh (down -v, then up --build)"
  echo "flush_ms    $(flush_ms)"
} >"$OUT/meta.txt"
log "results in $OUT"

trap cleanup EXIT INT TERM
RUN_IDS= SLICE_RUN_IDS=

if has spark-slice "$ENGINES"; then
  # A fresh start: Spark recreates its tables and starts from the latest offset, so it
  # skips the old backlog; once it has stored a batch it stops, and from then on it
  # resumes from its checkpoint and stores every measured run.
  spark_stop; spark_fresh; drop_spark_tables
  spark_start latest ""
  wait_until "Spark's first rows" 300 caught_up telemetry_spark
  spark_stop
fi
if has flink-slice "$ENGINES"; then
  # A fresh start, as for Spark: new tables, and the slice's group forgotten, so its
  # first start reads from the latest offset and later starts resume from its commits.
  job_cancel "$SLICE_JOB_NAME"; drop_slice_tables; create_slice_tables
  $COMPOSE exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
    --delete --group "$SLICE_JOB_NAME" >/dev/null 2>&1 || true   # fails harmlessly if it never existed
fi

# Each engine's runs back to back, in the order of ENGINES: the Flink pipeline is never
# stopped between its runs, so it never restarts on a 20-minute backlog (the first full
# run's Flink runs 1 and 2 started before it had settled).
if has latency "$TESTS"; then
  for engine in $ENGINES; do for n in $(seq 1 "$RUNS"); do latency "$engine" "$n"; done; done
fi
if has tput "$TESTS"; then
  if has flink-pipeline "$ENGINES" && has spark-slice "$ENGINES"; then for n in $(seq 1 "$RUNS"); do tput "$n"; done; fi
  if has flink-slice "$ENGINES"; then for n in $(seq 1 "$RUNS"); do tput_slice "$n"; done; fi
fi
if has correctness "$TESTS"; then
  if has spark-slice "$ENGINES"; then correctness telemetry_spark_1m "$RUN_IDS"; fi
  if has flink-slice "$ENGINES"; then correctness telemetry_flink_1m "$SLICE_RUN_IDS"; fi
fi
log "done: $OUT"
