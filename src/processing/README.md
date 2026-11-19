# Processing

**Pod:** Processing. [docs/plan/tasks.md](../../docs/plan/tasks.md) lists the people, and [`.github/CODEOWNERS`](../../.github/CODEOWNERS) requests their reviews.

Flink job reading `valid-events`: event-time windows, late-event flagging,
deduplication, and an idempotent upsert into TimescaleDB.
Spark runs the same rule on the same input for the comparison slice only.

See the correctness model in [ADR-0002](../../docs/decisions/adr/0002-correctness-model.md), the engine choice in [ADR-0006](../../docs/decisions/adr/0006-stream-processing-stack.md), and the [valid-events](../../docs/contracts/valid-events.md) and [database](../../docs/contracts/database.md) contracts.

**Where your files go in the stack:** submit a job in this folder with `make flink-run JOB=<job>.py`. It runs from the `flink-client` container, where this folder is mounted at `/opt/pulse/processing`. See [deployment](../../docs/architecture/deployment.md#where-each-pods-files-go).

## Layout

| Path | What |
|---|---|
| `job/print_valid_events.py` | PRC-01 PyFlink job: reads `valid-events`, parses each value, prints it |
| `job/valid_event.py` | The `valid-events` value as a dataclass. Pure Python, unit-tested in `tests/unit/test_valid_event.py` |
| `job/thin_slice.py` | PRC-02/PRC-03 PyFlink job: reads `valid-events`, applies `quality.py`, upserts `telemetry` and `device_state`, inserts `quality_events` |
| `job/db_rows.py` | PRC-02/PRC-03 SQL and event-to-row mapping, and the late rule. Pure Python, unit-tested in `tests/unit/test_db_rows.py` |
| `job/quality.py` | PRC-03 rule for one key: late, duplicate, gap. Pure Python, unit-tested in `tests/unit/test_quality.py` |
| `reconciliation/outcomes.py` | PRC-05 rule: one outcome for every expected seq of a run. Pure Python, unit-tested in `tests/unit/test_outcomes.py` |
| `reconciliation/reconcile.py` | PRC-05 service (`reconciliation` in Compose): a pass every 60 s, `/metrics` on 8000, and `--final` for a run |
| `reconciliation/m1.sh` | PRC-05: the M1 test (30 min of `soak-200` with F1's failures, then the final pass) |
| `tools/late_check.py` | PRC-03-late: injects `late` through the emulator API and checks each held event in the database ([benchmarks](../../docs/benchmarks.md)) |
| `tools/produce_example.py` | Sends the contract example to `valid-events`, until the validator (ING-04) produces real ones |
| `comparison/spark_slice.py`, `comparison/spark_tables.sql` | REL-05: the comparison slice on Spark. It stores `valid-events` in `telemetry_spark`, and `telemetry_spark_1m` computes the minute, as Flink and `telemetry_1m` do. Runs in the `spark` service: `make comparison` |
| `comparison/bench.sh` | PRC-06: delay, throughput and correctness of the Flink pipeline, the Spark slice and the Flink slice, one engine at a time, 3 runs each ([test plan](../../docs/test-plan.md#engine-comparison)). Writes TSV files to `comparison/results/<UTC time>/`: `make comparison-bench` |
| `comparison/flink_slice.py` | PRC-06: the slice on Flink with only the work the Spark slice does (parse each event, upsert it into `telemetry_flink`), for a fair comparison. `bench.sh` runs it (`flink-slice` in `ENGINES`, on by default) and creates and drops its tables |
| `engine-comparison/` | PRC-06 spike (Oct 16–20), before the pipeline existed: Flink SQL and PySpark windows on a Kafka of its own, not `valid-events`. Historical; results in [RESULTS.md](engine-comparison/RESULTS.md) and PRC-06-lat / PRC-06-tput in [benchmarks](../../docs/benchmarks.md). The PRC-06 runs on the pipeline are in `comparison/` |
| `plan-b-readiness/` | PRC-09: the ADR-0002 late and gap rules on Spark and on PyFlink, for the Plan B decision. Results in its README |

## PRC-01: run the spike

From the repo root:

```bash
make up
make flink-run JOB=job/print_valid_events.py
```

The job ships `valid_event.py` to the TaskManager itself (`add_python_file`), so no
`-pyfs` is needed.

Without `make` (for example Git Bash on Windows), run what those two targets run.
`MSYS_NO_PATHCONV=1` stops Git Bash from rewriting `/opt/...` into a Windows path:

```bash
docker compose up -d --build
MSYS_NO_PATHCONV=1 docker compose run --rm flink-client run -m flink-jobmanager:8081 -d \
  -py /opt/pulse/processing/job/print_valid_events.py
```

On Windows, if `topics` fails with `set: pipefail: invalid option name`, Git checked
out `infra/kafka/create-topics.sh` with CRLF line endings (`core.autocrlf=true`).
Re-check it out with LF:
`rm infra/kafka/create-topics.sh && git -c core.autocrlf=false checkout -- infra/kafka/create-topics.sh`.
If Grafana cannot bind port 3000 (`An attempt was made to access a socket in a way
forbidden`), Windows has reserved that port; set `GRAFANA_PORT`, for example to 3300.

Then send the contract example. From the host, with `confluent-kafka` installed:

```bash
python src/processing/tools/produce_example.py --count 3
```

Or with no local Python, from a container on the `pulse` network:

```bash
docker run --rm --network pulse_pulse -v "$PWD:/repo" python:3.12-slim sh -c \
  "pip install -q confluent-kafka==2.6.1 && python /repo/src/processing/tools/produce_example.py --bootstrap kafka:9092 --count 3"
```

`print()` writes to the **TaskManager's** stdout, not to the terminal that submitted the job:

```bash
docker compose logs flink-taskmanager | grep PARSED
# PARSED ValidEvent(device_id='pulse-dev-003', ts='2026-10-15T18:02:11.201Z', seq=412, ...)
```

- Flink UI: http://localhost:8082 (8081 stays free, see [deployment](../../docs/architecture/deployment.md))
- Jobs on the cluster: `make flink-jobs`
- Stop: `make down`

A value whose field set differs from the contract prints as `UNPARSED (...)`, and the
job keeps running.

The job checkpoints every 10 s (at-least-once; `CHECKPOINT_MS` changes it), and the
source commits its offsets to the `prc-01-print` group on each checkpoint. A fresh
submit resumes from those offsets, so it does not print the topic again; the first
submit, with no offsets yet, starts at the earliest one. Restoring from a
checkpoint after a TaskManager kill is in [PRC-04](#prc-04-checkpointing-and-f2-recovery).

The Flink UI may show one or two failed checkpoints right after a submit ("triggering
task ... is not being executed"). That is the task still starting its Python worker
(about 20 s); the checkpoints after it complete.

`docker logs` keeps a container's output across restarts, so after a Docker restart
the earlier lines are still there; `docker compose logs -t` shows when each was printed.

## PRC-02: run the thin slice

From the repo root, `make up` starts the stack and submits this job (#71). Do not also run
`make flink-run JOB=job/thin_slice.py`: that starts a second copy. To start it by hand
instead, use `FLINK_JOB= make up` first. Then:

```bash
make flink-jobs                      # prc-02-thin-slice (RUNNING)
python src/processing/tools/produce_example.py --count 3
```

Then look at the rows:

```bash
docker compose exec timescaledb psql -U pulse -d pulse \
  -c "select device_id, seq, ts, is_late, stored_at from telemetry order by stored_at desc limit 5" \
  -c "select device_id, seq, ts, last_seen_at from device_state"
```

What the job does, per event:

- **`telemetry`:** upsert on the identity `(source_id, run_id, device_id, seq)` plus `ts`
  (the hypertable key). A re-delivered event updates its row; it never adds one, and it
  never changes `is_late` or `stored_at` ([database contract](../../docs/contracts/database.md)).
- **`device_state`:** upsert on `(source_id, device_id)`, only when the event's `ts` is
  newer than the stored one, so a late event never overwrites newer state.
- **`is_late`** ([ADR-0002](../../docs/decisions/adr/0002-correctness-model.md)): true when
  `ts` is more than 10 s below the highest `ts` seen so far for the same
  `(source_id, run_id, device_id)`. Late events are stored, never dropped. It is the same
  rule as `plan-b-readiness/adr0002.py`, and `tests/unit/test_db_rows.py` checks they agree.

Both sinks flush every 50 ms, on each checkpoint, or at 1,000 rows, whichever comes
first (`FLUSH_MS`, `BATCH_ROWS`). It was 200 ms until REL-07 (M7) measured the change;
`FLUSH_MS=200 make up` submits the job with the old value.
The job checkpoints every 10 s (at-least-once) and commits its offsets to the
`prc-02-thin-slice` group, so a fresh submit resumes where the last one stopped. Events re-read after a restart land on their existing rows.

To check that a restart stores no duplicates, cancel the job, rewind its offsets, submit
again, and count:

```bash
make flink-jobs                      # note the job id, then cancel it in the Flink UI
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group prc-02-thin-slice --topic valid-events --reset-offsets --to-earliest --execute
make flink-run JOB=job/thin_slice.py
docker compose exec timescaledb psql -U pulse -d pulse -tAc \
  "select count(*) - count(distinct (source_id, run_id, device_id, seq)) from telemetry"   # 0
```

The job needs `flink-connector-jdbc` and the PostgreSQL driver in `/opt/flink/lib`; the
Flink image ([infra/flink/Dockerfile](../../infra/flink/Dockerfile)) adds both. PyFlink 1.20's
`JdbcSink.sink()` does not work with connector 3.3.0 (it looks for a method that moved to
`RowJdbcOutputFormat`), so `thin_slice.py` builds the sink itself in `jdbc_sink()`.

The job runs at parallelism 1. A Python key selector above the source's parallelism gets
events round-robin and loses the per-device order ADR-0002 needs.

## PRC-03: event time and quality

The same job as PRC-02. From the repo root, with the stack up (`make up`):

```bash
make flink-run JOB=job/thin_slice.py
```

If a PRC-02 build of the job is already running, cancel it in the Flink UI first
(`make flink-jobs` shows its id), or both copies write to the database.

Per `(source_id, run_id, device_id)`, `job/quality.py` decides for each
event, in arrival order:

- **Late:** stored with `is_late` (the PRC-02 rule above) and a `late` row.
- **Duplicate:** a seq this key already stored. It is not stored again, and gets a
  `duplicate` row. The database upsert stays as a second guard.
- **Gap:** a jump in seq leaves the missing seqs waiting 10 s of event time. One that
  arrives in time gets no row. One still missing once the watermark passes the event
  that revealed it gets a `gap_pending` row; if it arrives later it also gets a
  `gap_closed` row.

The rows go to `quality_events` through a third sink (insert-only, `ON CONFLICT DO
NOTHING`). `detected_at` is always an event time, so rows written again after a restart
are skipped. The [database contract](../../docs/contracts/database.md#quality_events) has
the full rules. The key's state is kept as JSON in Flink keyed state and checkpointed
with the offsets.

Known limit: the 10 s wait moves only when the same device sends again, so a device
that stops within 10 s of revealing a gap never gets its `gap_pending` rows.
Reconciliation (PRC-05) still labels those seqs.

Look at the rows:

```bash
docker compose exec timescaledb psql -U pulse -d pulse \
  -c "select kind, count(*) from quality_events group by kind" \
  -c "select device_id, seq, kind, detected_at from quality_events order by detected_at desc limit 10"
```

To check that late events are flagged (PRC-03-late in [benchmarks](../../docs/benchmarks.md)),
inject `late` and check each held event in the database. It needs only the Python
standard library:

```bash
python src/processing/tools/late_check.py --run-id warmup --delay-s 15                    # all 10 late
python src/processing/tools/late_check.py --run-id warmup --delay-s 5 --expect on-time    # none late
```

`--run-id` is the run the connector stamps on events: the id that
`make run-start PROFILE=soak-200` prints, or `warmup` before the first run. Start each
measured run with `make run-start`, so each gets its own `run_id`.

## PRC-04: checkpointing and F2 recovery

F2 ([test plan](../../docs/test-plan.md#failure-scenarios)) kills the Flink TaskManager
mid-run. The thin-slice job comes back from its last checkpoint with no loss and no
duplicates stored.

**What a checkpoint holds.** Every 10 s (`CHECKPOINT_MS`, at-least-once) Flink saves, as
one consistent snapshot:

- the Kafka offsets the job has read up to;
- each key's `quality.py` state (its max `ts`, the seqs it stored, its pending gaps);
- nothing in the JDBC sinks: they flush their batch before the checkpoint completes,
  so every row up to the snapshot is already in TimescaleDB.

Checkpoints go to `state.checkpoints.dir` on the `flink-checkpoints` volume
(`docker-compose.yml`), which the JobManager and TaskManager share.

**What happens on a kill.** The job loses its TaskManager and goes to `RESTARTING`. Once a
TaskManager registers again, Flink (with its default restart strategy, since none is set)
restores the last checkpoint and re-reads Kafka from the saved offsets. So:

- **No loss:** events after the checkpoint are still in Kafka and are read again.
- **No duplicates:** the events between the checkpoint and the kill are written a second
  time. `telemetry` and `device_state` upsert them onto the same rows, and the restored
  state was taken before they were seen, so they are not counted as duplicates either.
  Their `quality_events` rows have the same key and are skipped.

**Recover:** `docker compose start flink-taskmanager`. Docker does not restart a killed
container by itself. Don't run `make flink-run` while the job is `RESTARTING`: that starts
a second copy. The steps and timings are in the
[runbook](../../docs/runbook.md#failure-drills-f1-and-f2).

**Check it:** `make f2` runs the drill 3 times on `soak-200` and checks that no seq is
missing and none is stored twice for any device (REL-04, results in
[benchmarks](../../docs/benchmarks.md) row `REL-04-F2`). `make f2 RUNS=1 PROFILE=normal-10`
is a quick single run.

Out of scope for F2: a JobManager restart, or a cancel and resubmit. Neither restores
the checkpoint. A resubmit resumes from the committed Kafka offsets with empty
`quality.py` state.

## PRC-05: reconciliation

Every expected seq of a run gets exactly one outcome ([ADR-0002](../../docs/decisions/adr/0002-correctness-model.md)),
written to the `reconciliation` table. `make up` starts the `reconciliation` service. Every 60 s
([L-recon-live](../../docs/decisions/log.md)) it takes the current run (the newest `run_started` in the
ingest ledger) and:

1. copies the run's `GET /control-record` entries into `control_record`;
2. loads `telemetry`, `dlq_events`, the ledger's `gap` records, and the `(device, seq)` pairs seen in
   `raw-events` (read from the topic's start by a background consumer);
3. gives its outcome, with `outcomes.py`, to each seq that reached `raw-events` more than 30 s ago;
4. writes the rows that changed, and marks each anomaly `seen` or `not_seen`;
5. sets `pulse_reconciliation_unexplained` (the health view's Unaccounted panel) and
   `pulse_reconciliation_last_pass_timestamp_seconds`.

A run's expected seqs are, per device, 1 up to the highest seq any source names. Its devices are
`pulse-dev-001` up to the `device_count` of the newest control-record `profile` entry at or before
the run's start, so a device with no events in the run is expected at seq 1 and shows as
`unexplained`. After an emulator restart (`stream_started` has no count) only the devices some
source names are expected. Which outcome wins when a seq matches several is
[L-recon-order](../../docs/decisions/log.md) (Draft):

| Order | Outcome | Evidence |
|---|---|---|
| 1 | `O8_recovered`, `O2_stored_late`, `O1_stored` | the `telemetry` row (`origin`, `is_late`) |
| 2 | `O3_dlq` | a `dlq_events` row for `(device, seq)`, or a `malformed` corrupt entry's `seq_replaced` matched to an unreadable-seq row of that device; an entry inside a gap range takes no row (T2.7) |
| 3 | `pipeline_loss` | in `raw-events`, but neither stored nor in the DLQ |
| 4 | `O4_dropout` | the control record's `first_missing_seq` … `last_missing_seq` |
| 5 | `O5_connection_gap` | a ledger `gap` record's `missing` range; for a device in its `not_seen_after`, the seqs above `last` and below that device's next dropout's `first_missing_seq`; or a held late event released during its outage |
| 6 | `O7_discarded_by_reset` | a held late event with a reset after its hold and before its release (T2.6) |
| — | `unexplained` | none of the above |

`pipeline_loss` and `unexplained` must both be 0. O6 (warm-up) is not produced: a run's seqs start at
1, and what a late connect missed is in the connector's gap record (O5).

**During F2.** The 30 s horizon comes from `raw-events`, so it keeps moving while Flink stores
nothing: what reached Kafka but was not stored counts as `pipeline_loss`, and Unaccounted rises.
It falls back to 0 on the first pass after Flink has caught up. A pass runs every 60 s, so an
outage shows only once it is longer than 30 s plus the wait for the next pass (up to 90 s).

**Final pass.** A run ends at the next run's `run_started` (#19). End it with a short cooldown run,
not `/stop`: `/stop` drops what the emulator still holds (its send queues and held late events), and
those seqs would be unexplained. The cooldown run needs devices, or the connector never writes its
`run_started`.

```bash
make run-start PROFILE=normal-10    # cooldown run: ends the run before it
make recon-final RUN=<run_id>       # every seq of the run, in its own container; prints the counts
```

`recon-final` waits until 30 s (the L-recon-live settle horizon) have passed since the next
`run_started`, so late events and pipeline delay are in. It exits 0 when nothing is unexplained,
1 when something is, and 2 when the run has no next `run_started` yet (it is still streaming).
After that, `/stop` only drops cooldown events, which nobody counts.

On exit 0 or 1 it also upserts the run's row in `reconciliation_final` (`expected`,
`unaccounted` = `pipeline_loss` + `unexplained`, `finalized_at`;
[database](../../docs/contracts/database.md#reconciliation_final)), so the health view can
tell a final count from the last live pass (#98). Running it again replaces the row. Exit 2
writes none, so the run stays *not final*.

**M1** ([test plan](../../docs/test-plan.md#m1-zero-unexplained-events)): `src/processing/reconciliation/m1.sh` runs it end to end and exits 0 when nothing is unexplained.

Look at the result:

```bash
docker compose exec timescaledb psql -U pulse -d pulse \
  -c "select outcome, count(*) from reconciliation where run_id = '<run_id>' group by outcome" \
  -c "select scenario, coverage, count(*) from control_record where run_id = '<run_id>' group by 1, 2"
```

If the tables were created before the database contract's current keys (for example
`control_record` keyed on `record_kind`), the inserts fail with "no unique or exclusion constraint
matching the ON CONFLICT specification": run `make db-reset`.
