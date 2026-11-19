# Test plan

How we prove the success criteria, the two failure scenarios, the engine comparison
and the profiling method. The targets are defined in
[requirements](requirements.md#metrics). The rules for any measured run are in the
[runbook](runbook.md), so they are not repeated here.

Official numbers come from the demo laptop ([L-measure-env](decisions/log.md),
Draft).

## Acceptance checks

### M1: zero unexplained events

- **Procedure:**
  1. `make reset`
  2. `POST /profile soak-200` to start the run
  3. 30 minutes of `soak-200`, with failures injected as in F1
  4. Run the reconciliation job.
- **Pass:** every expected seq of the run has exactly one outcome
  ([ADR-0002](decisions/adr/0002-correctness-model.md)), and the counts of pipeline
  loss and unexplained are both 0.
- **Source of truth:** the control record, `raw-events`, `ingest-ledger` and the
  database.

### M2: invalid events isolated

- **Procedure:** in the same run, compare the `dlq_events` rows with every
  `corrupt` and `schema-change` anomaly in the control record, matched by
  (device, seq) or `seq_replaced`.
- **Pass:**
  - 100 % of the injected invalid events that we received are in the DLQ, each with
    a reason.
  - After a replay, every renamed-field event is stored as O8.
- **Source of truth:** the control record.

### M3: p95 end-to-end delay ≤ 5 s

- **Procedure:** a 30-min clean `soak-200` run. Compute the delay per row as
  `stored_at − ts`, plus the live-view refresh bound (≤ 1 s)
  ([metrics contract](contracts/metrics.md)).
- **Pass:** the p95 over the run is ≤ 5 s, and the health view shows it.
- **Note:** run latency acceptance and failure demos separately. One 120 s stall
  alone can push the p95 over 5 s.

### M4: agreed failures handled

- **Procedure:** run F1 and F2 (below) 3 times each.
- **Pass:**
  - Each run shows detection on the health view within 2 min.
  - The documented recovery steps work.
  - Detection and recovery times are recorded for every run.

### M5: setup from a fresh clone ≤ 30 min

- **Procedure:** a member who did not write the setup clones the repo on a clean
  laptop and follows the README only, with a timer running.
- **Pass:** the core stack is up and the live view shows data within 30 min.

### M6: engine comparison

See [engine comparison](#engine-comparison).

- **Pass:** a written conclusion that reports delay and throughput on both engines.
- **Result so far (historical, M-yiting-2, Nov 16;
  [PRC-06-pipe-lat, -tput, -ok](benchmarks.md#tests)).** On the same work (parse,
  upsert, the same per-minute aggregate), the Flink slice had lower delay than the
  Spark slice (p95 0.28 s vs 0.39–0.41 s), slightly higher throughput (2,581–2,857 vs
  2,352–2,424 rows/s) and used far less CPU in the delay window (12–14 % vs 80–85 % of
  a core). Both matched the Flink pipeline's per-minute rows exactly. The Flink
  pipeline is the slowest (p95 0.53 s, 1,030–1,320 rows/s) because it also runs the
  quality rule and writes `device_state` and `quality_events`; that is the cost of that
  work, not of the engine. This is not the October spike (PRC-06-lat, PRC-06-tput),
  which ran JVM-only windowed jobs on a Kafka of its own; the two are not compared.
- **Open:** the input rate does not match. Load below cites ≈143 ev/s delivered at
  `soak-200` (T01, measured on M2 on Oct 5); in this run each 900 s backlog held about
  169,800 rows, about 189 rows/s. The two were measured on different machines and in
  different ways, and the cause is not known. Run the comparison again on the demo
  laptop (REL-06) before this result is final, and check the delivered rate there.

### M7: measured improvement

See [profiling method](#profiling-method).

- **Pass:** one bottleneck changed, and the same test reported before and after.

## Failure scenarios

Agreed on Oct 15 ([L-failures](decisions/log.md)).

| | F1: bad-data burst | F2: component stop |
|---|---|---|
| **What** | 50 corrupt events (mixed) plus a 15 s schema change | The Flink TaskManager is killed mid-run |
| **Detected by** | The DLQ count and reason panels | Consumer lag rises, and the live view goes stale on the health view |
| **Impact** | Bad events are kept out of the live view, and the stream keeps flowing | The live view stops updating until Flink is back. Events keep landing in Kafka, so nothing is lost. |
| **Recovery** | Bad events go to the DLQ. Renamed-field events are replayed after the rename is added to the validator's alias map ([ADR-0009](decisions/adr/0009-dlq-replay-path.md); steps in the [runbook](runbook.md#failure-drills-f1-and-f2)). Corrupt events stay in the DLQ for inspection. | Flink restarts from its last checkpoint: no loss, and no duplicates stored |
| **Target** | Detected in ≤ 2 min; recovery steps documented and timed over 3 runs | Detected in ≤ 2 min; recovery steps documented and timed over 3 runs |
| **Pass** | 100 % of the injected invalid events we received are in the DLQ; replayed events are stored; 0 unexplained loss | 0 unexplained loss and 0 duplicates stored, checked by reconciliation |

F1 recovery time runs from the first `dlq_at` of the burst to the `stored_at` of the
last recovered row.

`make f1` and `make f2` run both scenarios 3 times and record the times
([drills](../src/reliability-devops/drills/README.md), REL-04). The results are rows
`REL-04-F1` and `REL-04-F2` in [benchmarks](benchmarks.md#tests), and the recovery
steps are in the [runbook](runbook.md#failure-drills-f1-and-f2).

## Engine comparison

Agreed on Oct 15 ([L-comparison](decisions/log.md)), method agreed on Nov 10 on #20
([L-comparison-late](decisions/log.md)). The comparison is time-boxed.

- **Slice:** the 1-min average heart rate per device, computed from `valid-events`.
- **Engines:** Flink and Spark Structured Streaming, run as three jobs (named as in
  `ENGINES`). All read the same Kafka topic, so the input is identical. Spark never
  reads the emulator.
  - **Flink pipeline** (`flink-pipeline`, `thin_slice.py`) is the job as the pipeline
    runs it, storing in `telemetry`. It does more per event: the quality rule and the
    `device_state` and `quality_events` writes. Its numbers show what that work costs,
    not the engine.
  - **Spark slice** (`spark-slice`, `spark_slice.py`) upserts each event into
    `telemetry_spark` with the pipeline's key, and `telemetry_spark_1m`, defined like
    `telemetry_1m`, computes the minute.
  - **Flink slice** (`flink-slice`, `flink_slice.py`) does the same work on Flink:
    parse each event, upsert it into `telemetry_flink`, and `telemetry_flink_1m`
    computes the minute. It uses the pipeline's parser, JDBC sink and settings. The
    Spark slice against the Flink slice is the fair comparison.
- **One engine at a time** (risk R5). The others are stopped, so none takes CPU from
  the one measured.
- **Load:** `soak-200`, the highest the emulator sends (≈143 ev/s delivered, T01). It
  has no higher preset, so a preloaded backlog replaces the step load.
- **Output:** a short written conclusion with the numbers. Add the numbers to
  [benchmarks](benchmarks.md).

`make comparison-bench` runs all three tests 3 times each on all three engines
([`comparison/bench.sh`](../src/processing/comparison/bench.sh)); `ENGINES` picks a
subset, for example `ENGINES="spark-slice flink-slice"`. The Spark slice and Flink
slice tables exist only while it runs.

**How to run.**

1. **Conditions.** Run with the charger connected, with nothing else running on the
   machine but this stack, and not straight after hours of other load. On M-yiting-2,
   runs on battery, or plugged in but after hours of continuous load, swung (Flink
   pipeline delay windows at p95 5–10 s, against 0.53 s otherwise); other services
   would compete for the same CPU.
2. **A compose project of its own.** `bench.sh` starts its project from empty volumes
   (`down -v`, then `up --build`, as `make bench --fresh` does), so every run starts
   with the same database size and Kafka backlog and a new Flink TaskManager (one
   left up for hours of job submits ran out of metaspace). It refuses the default
   project, which holds the team's working data. The two projects share container
   names and ports: bring the default stack down first (`docker compose down`; its
   volumes stay), and back up afterwards (`COMPOSE_PROJECT_NAME=pulse-bench docker
   compose down`, then `make up`).
3. **A quick check, then the full run.** `COMPOSE_PROJECT_NAME=pulse-bench RUNS=1
   MEASURE_S=60 BACKLOG_S=60 make comparison-bench` (about 25 min) shows that
   everything runs; then `COMPOSE_PROJECT_NAME=pulse-bench make comparison-bench`
   (about 4.5 h). Without `make` (Windows), run `bash src/processing/comparison/bench.sh`
   with the same variables. Results go to `src/processing/comparison/results/<UTC
   time>/`; `meta.txt` records the machine (its id from `src/tools/bench/machines.json`),
   the project and `FLUSH_MS`.
4. **Check the run.** The log ends with `done:` and the exit code is 0; every backlog
   was read in full (`tput.tsv`: the Flink pipeline and the Spark slice read the same
   row count); `correctness.tsv` has 0 in `one_side_only` and `differ` on every run;
   the cleanup left no `telemetry_spark*` or `telemetry_flink*` table. A run that
   fails one of these is not recorded.
5. **Record it.** Add rows to [benchmarks](benchmarks.md) (IDs as its rules say),
   with the machine in `meta.txt`; the docs cite the run on the demo laptop (M-tamir),
   and a run on another laptop gets rows of its own. Commit only the results
   directory the rows cite. Write the conclusion (the
   **Output** above) from those rows.

| Measure | Definition | Procedure |
|---|---|---|
| **Delay** | `stored_at − validated_at` per row: from the validator's write to `valid-events` to the row stored. This is the engine plus its database write, the store stage inside M3's delay. Report p50, p95 and max. | A fresh `soak-200` run. Wait until the engine has caught up and settled (every row stored in the last 30 s is under 10 s late), then 60 s warm-up, then a 600 s window. Rows with `validated_at` in the window count. Each engine's runs are back to back, in the order of `ENGINES` (Flink pipeline, Spark slice, Flink slice by default), so the Flink pipeline is not restarted on a backlog between its runs. |
| **Throughput** | Rows stored per second while reading a preloaded backlog, over the middle 80 % of the backlog rows by `stored_at`. This is the most the engine can store, not the input rate. | All engines stopped, a fresh run sends for 900 s into `valid-events`. Then the Flink pipeline reads it, then the Spark slice reads the same offsets (at most 10,000 rows per micro-batch). Both must store the whole backlog. The Flink slice reads a backlog of its own, built the same way, so the Spark slice and the Flink slice read backlogs of the same length but not the same events. |
| **Correctness** | After the aggregates are refreshed, `telemetry_1m` (the Flink pipeline) matches `telemetry_spark_1m` over the Spark slice's runs and `telemetry_flink_1m` over the Flink slice's runs, row for row: same (minute, device, activity) rows and the same values. | The Flink pipeline and the slice catch up and settle (all 3 partitions current), both aggregates are refreshed over the runs, and the last 2 minutes are left out. |
| **Resources** | Average CPU and peak memory per container (`docker stats`, every second) | Over each delay window and each backlog read |

## Profiling method

Agreed on Oct 15 ([L-profiling](decisions/log.md)).

1. **Baseline.** Run a 30-min `soak-200` and split the delay by stage, using the
   carried timestamps in the [metrics contract](contracts/metrics.md).
2. **Profile.** Use py-spy for the Python services, Flink metrics (busy time,
   backpressure), `pg_stat_statements` for the database, and Prometheus.
3. **Fix** the stage with the largest share of the p95 delay. Make one targeted
   change.
4. **Measure.** Run the same test 3 times before and 3 times after the change.
   Report the p95 delay and the throughput.

**With the bench** ([`src/tools/bench/`](../src/tools/bench/README.md)), on the demo
laptop, in a compose project of its own, with `docker-compose.profiling.yml` on both
sides of the pair (it loads `pg_stat_statements`):

```bash
export COMPOSE_PROJECT_NAME=pulse-bench COMPOSE_FILE=docker-compose.yml:docker-compose.profiling.yml
make bench ARGS="soak --fresh --profile-tools --name baseline"   # steps 1 and 2
make bench ARGS="soak --fresh --name before-1"                   # step 4: 3 before, 3 after
```

py-spy adds load, so the six measured runs leave `--profile-tools` off.

## Component tests

These run against the real emulator and the Compose broker, except T2.9, which
inserts rows straight into TimescaleDB.

**Connector (Ingestion):**

| Test | Setup | Pass when |
|---|---|---|
| T1.1 Clean | `soak-200`, 30 min | Raw lines match the lines the emulator sent (seq contiguous per device); 0 ledger outage intervals |
| T1.2 Kafka down | `docker pause` Kafka for 120 s, then resume | The connector is never evicted (`connected_clients` stays 1); 0 seq gaps |
| T1.3 Forced eviction | Stop the connector process past the eviction time, then continue it | The backlog drains, a new connection opens, and a ledger `gap` covers exactly the missing seqs |
| T1.4 Emulator restart | Stop and start the emulator container | Reconnect with backoff, a ledger interval, and a new run seen downstream |
| T1.5 Corrupt | Inject `corrupt` with count 50, mode `mixed` | The raw line count equals the lines sent, and malformed lines are byte-exact in `raw-events` |
| T1.6 Oversize line | A fake TCP source sends one huge line (the emulator cannot) | Memory stays bounded; one record is flagged `oversize`; the next line is fine |
| T1.7 Disconnect | The connector closes the socket for 5 s | A ledger interval of 5 s; missing ≈ 5 × rate across all devices |
| T1.8 Run start | Launch, connect, `POST /profile soak-200` | Every device starts the run at seq 1, and earlier events are warm-up (O6) |
| T1.9 Cost | `soak-200`, then the host ceiling | Connector CPU per event is measured |

T1.3, T1.4 and T1.7 are automated in `tests/smoke/test_watchdog.py` (`make up` first).
T1.7 uses the connector's test hook (`SIGUSR2`, on when `CONNECTOR_TEST_HOOKS=1`), and
T1.3 runs only with `WATCHDOG_T13=1`, because it waits for a real eviction. Each
checks the `gap` record against `raw-events`: the missing seqs must be exactly its ranges.

**Correctness (Processing):**

| Test | Setup | Pass when |
|---|---|---|
| T2.1 Each scenario | `dropout`, `corrupt` mixed, `late`, `schema-change`, 5 runs each | 0 unexplained; each injected anomaly matched by seq |
| T2.2 Combined | Inject `combined` | The same, and late events inside the rename window carry the old names and are not sent to the DLQ for schema |
| T2.3 Duplicates | Re-produce 1,000 raw records, then restart the Flink TaskManager | Stored count unchanged; duplicate count = 1,000, also after the restart |
| T2.4 Profile change mid-run | `POST /profile soak-200` at 10 min | A new run, and no false gap from old-pass stragglers |
| T2.5 Late across a profile change | Inject `late`, then `POST /profile` within 5 s | Old-run late events land in the old run |
| T2.6 Reset with late pending | Inject `late` with count 10, then `POST /reset` within 1 s | Held events become O7, not unexplained |
| T2.7 Connection gap plus anomaly | Disconnect for 5 s during a `corrupt` inject | Overlapping seqs become O5, and the anomaly is reported as "not seen" |
| T2.8 DLQ replay (F1) | Inject `corrupt` count 50 plus `schema-change`, add the rename (`hr_bpm` → `heart_rate_bpm`, `spo2` → `spo2_pct`) to `src/ingestion/validator/aliases.json`, which ships empty, and wait until the validator container sees it; run `pulsectl dlq replay --run <run>` (`make dlq-replay`). Automated: `pytest tests/smoke/test_dlq_replay.py -m smoke` (ING-06); until reconciliation is built it checks O8 by its definition, a `telemetry` row with `origin = dlq_replay` | Every renamed row becomes O8; malformed lines stay O3 (a new DLQ record each, linked by `replay_of`); a second replay re-sends nothing |
| T2.9 History under late events | `psql -U pulse -d pulse -f src/storage-serving/timescaledb/checks/late_history.sql` (rows inserted straight into `telemetry`, no emulator): events 5 s and 15 s late, a DLQ replay into a minute 10 min ago, and one 2 days ago | The 5 s and 15 s events are in their minute at once; the 10-min replay is in its minute after one run of the refresh policy; the 2-day replay is not, until a manual refresh over its range; every minute matches `telemetry`. Exit code 0 |

The existing unit and contract tests (`tests/`) run in CI. CI produces no
success-criteria numbers.
