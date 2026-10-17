# Tasks

The build is split into tasks per pod, cut along the [seams](seams.md). Each task says:

- what it consumes (a contract, or an earlier task)
- what it produces
- what blocks it
- when it is due ([milestones](milestones.md))
- how we know it is done, which is a test-plan check or a contract example

**"Blocked by"** names only an earlier task or a contract's open question. Wherever a
contract has example messages, the consuming task can start before its producer is
done.

**Owners** are per pod (MVP §8). The pod's owners split each task between them at
sprint planning.

Each task is tracked as an issue on the GitHub Project. See the
[GitHub Project guide](github-project.md).

## Ingestion: Tamir Yirga, Chih-Liang Wang (backup Yiting Chen)

| id | task | consumes | produces | blocked by | milestone | done when |
|---|---|---|---|---|---|---|
| ING-01 | Answer the open questions in the `raw-events` and `ingest-ledger` contracts: the per-device run switch, the silence threshold, what to do when the local queue is full, the line-size cap, and the ledger event names. Bump both contracts to v1. | [raw-events](../contracts/raw-events.md), [ingest-ledger](../contracts/ingest-ledger.md) | Contracts v1 | — | Oct 21 | A PR merged with a review from Processing |
| ING-02 | Production connector read path. A thin loop frames lines on `\n`. The key comes from a byte scan for `pulse-dev-[0-9]{3,}`, with the `unknown` and `key_fallback` fallback. It sets every header from the contract, and the producer is asynchronous with `acks=all` and idempotence. SIGTERM flushes the producer. | [source](../contracts/source.md) | `raw-events` | ING-01 (header values) | Oct 23 | T1.1, T1.5 and T1.8 pass. A unit test covers the key scan for normal, truncated, garbage, no-id and `pulse-dev-1000` lines. |
| ING-03 | Watchdog and ingest ledger. Poll `/status` at 1 Hz, detect eviction and silence, reconnect, and write every event type in the contract, including `gap`. | [ingest-ledger](../contracts/ingest-ledger.md) | `ingest-ledger` | ING-01, ING-02 | Oct 30 | T1.3, T1.4 and T1.7 pass |
| ING-04 | Validator service. Use `jsonschema` against `emulator/schema.json`. Write `valid-events` and `dlq-events`, each with `contract_version`. A DLQ record lists every failure in `detail`. | [raw-events](../contracts/raw-events.md) (build against its examples) | `valid-events`, `dlq-events` | X-01 (ADR-0004 sign-off) | Oct 23 | The three examples in the dlq-events contract give exactly the documented records. A 10-min clean run gives 0 DLQ records. |
| ING-05 | DLQ sink. Read `dlq-events` into the `dlq_events` table, and `ingest-ledger` into the `ingest_ledger` table. | [dlq-events](../contracts/dlq-events.md), [ingest-ledger](../contracts/ingest-ledger.md), [database](../contracts/database.md) | `dlq_events` and `ingest_ledger` rows | STO-01 | Oct 30 | Every DLQ and ledger message has a row, and the counts match the topics after F1 |
| ING-06 | `pulsectl dlq replay` (ADR-0009). Select rows whose `replayed_at` is empty (by run, reason or time), set it, and re-publish each row's exact bytes (`raw_line_b64`) to `raw-events` with `origin=dlq_replay` and `replay_of`. | `dlq_events` | `raw-events` (replays) | ING-05, X-01 (ADR-0009 sign-off) | Nov 13 | T2.8 passes; a second replay re-sends nothing |
| ING-07 | `/metrics` on the connector and the validator, exactly as named in the metrics contract | [metrics](../contracts/metrics.md) | Prometheus metrics | ING-02, ING-04 | Oct 30 | Prometheus scrapes every connector and validator metric in the contract |
| ING-08 | The shared `pulse-py` image for every Python service (connector, validator, DLQ sink, replay, reconciliation) | [deployment](../architecture/deployment.md) | `pulse-py` image | — | Oct 23 | The connector and validator run from it under `make up` |
| ING-09 | `pulsectl run start`: mint `run_id`, announce it to the connector (`POST /run`), then call `POST /profile`. The connector writes `run_started` and switches each device on its own seq reset. | [raw-events](../contracts/raw-events.md#runs) | Run boundaries in `raw-events` and `ingest-ledger` | ING-02 | Oct 23 | T2.4 and T2.5 pass: a mid-run profile change gives a new `run_id`, with no collisions and no false gaps |

## Processing: Garima Daryani, Yiting Chen (backups Tamir Yirga, Richa Sundarbhai Padhariya)

| id | task | consumes | produces | blocked by | milestone | done when |
|---|---|---|---|---|---|---|
| PRC-01 | Flink spike. A job that reads `valid-events`, fed with the contract example by a small producer script, and prints the parsed events. This is R1's mitigation. | [valid-events](../contracts/valid-events.md) | A working job skeleton in `src/processing/` | — (run Flink as a standalone container until REL-02 lands) | Oct 19 | The job prints the example events. Then it runs under `make up` once REL-02 lands. |
| PRC-02 | Thin-slice Flink job. Upsert `telemetry` on the identity, and `device_state` with the out-of-order guard. The JDBC sink flushes on time (≤ 200 ms), not only on batch size. | `valid-events` | `telemetry`, `device_state` rows | PRC-01, STO-01 | Oct 23 | The live view updates from a live run; restarting the job stores 0 duplicate rows |
| PRC-03 | Event time and quality. 10 s watermark, `is_late`, dedup, seq tracking per (source_id, run_id, device_id), and `quality_events` | [ADR-0002](../decisions/adr/0002-correctness-model.md), [database](../contracts/database.md) | `is_late`, `quality_events` rows | PRC-02 | Oct 30 | T2.1 (late, dropout) and T2.3 pass |
| PRC-04 | Checkpointing and F2 recovery. After the TaskManager is killed, the job restarts from its last checkpoint. | [test plan F2](../test-plan.md#failure-scenarios) | F2 recovery steps | PRC-02 | Nov 13 | F2 passes 3 runs: detected ≤ 2 min, 0 loss, 0 duplicates stored |
| PRC-05 | Reconciliation job. Capture the control record into `control_record`, give every expected seq of a run one outcome, mark each anomaly `seen` or `not_seen`, write the `reconciliation` table, and publish `pulse_reconciliation_unexplained`. | `telemetry`, `dlq_events`, `ingest_ledger`, `GET /control-record` | `reconciliation` and `control_record` rows | PRC-02, ING-03, ING-05 | Nov 13 | M1 passes on a 30-min `soak-200` run, and T2.2, T2.6 and T2.7 pass |
| PRC-06 | Engine comparison. The 1-min average HR slice on Flink and on Spark, with the same Kafka input, then a written conclusion. | `valid-events` | Comparison numbers and conclusion | PRC-02, REL-05 | Nov 20 | M6: delay and throughput on both engines, added to [benchmarks](../benchmarks.md) |
| PRC-07 | Flink Prometheus reporter: busy time, backpressure, checkpoint duration, restarts | [metrics](../contracts/metrics.md) | Flink metrics | PRC-02, REL-03 | Oct 30 | The health view shows Flink backpressure and restarts |

## Storage & Serving: Richa Sundarbhai Padhariya (backups Garima Daryani, Aryan Singh)

| id | task | consumes | produces | blocked by | milestone | done when |
|---|---|---|---|---|---|---|
| STO-01 | TimescaleDB init script: the eight tables, hypertables, the continuous aggregate, retention and indexes, exactly as in the database contract | [database](../contracts/database.md) | The schema | — (run TimescaleDB as a standalone container until REL-02 lands) | Oct 21 | `make up` creates the schema from scratch, and the contract's example queries run |
| STO-02 | Grafana provisioning as code: TimescaleDB and Prometheus data sources, and dashboard JSON in the repo | [dashboards](../contracts/dashboards.md) | Provisioned Grafana | — (standalone Grafana container until REL-02 lands) | Oct 23 | A fresh `make up` shows the dashboards with no manual step |
| STO-03 | Live view: devices now, active/silent and freshness, refreshed every 1 s | `device_state` (build against hand-inserted rows) | Live view | STO-01, STO-02 | Oct 23 | Shows a live `soak-200` run; a dropout device turns silent |
| STO-04 | History panel: heart-rate trend over a run, by activity and device | `telemetry_1m` | History panel | STO-01, PRC-02 | Oct 30 | Shows a full run, filtered by run, device and activity |
| STO-05 | Trust and health view: stored, DLQ by reason, unaccounted, ingest rate, lag, p95 delay, source connection | [metrics](../contracts/metrics.md), [database](../contracts/database.md) | Health view | ING-07, PRC-05, PRC-07, REL-03 | Nov 13 | F1 and F2 each show on the view within 2 min, over 3 runs |
| STO-06 | Measure `device_state` against a naive scan of `telemetry` on the laptop (ADR-0003's planned measurement) | `telemetry`, `device_state` | A new row in [benchmarks](../benchmarks.md) | PRC-02 | Nov 20 | The row is added, and ADR-0003's evidence links it |
| STO-07 | README setup path: from a fresh clone to the live view | [deployment](../architecture/deployment.md) | README quickstart | REL-02 | Oct 30 (timed by Nov 13) | M5: a member who did not write it gets running in ≤ 30 min on a clean laptop |

## Reliability/DevOps: Aryan Singh (backup Chih-Liang Wang)

| id | task | consumes | produces | blocked by | milestone | done when |
|---|---|---|---|---|---|---|
| REL-01 | PR #1 must-fixes: Kafka `EXTERNAL://localhost:29092` listener, `.gitignore` (`.DS_Store`, `__pycache__`), a CI workflow (unit and contract tests, emulator checksums), and retarget to `main` | — | Merged boilerplate | — | Oct 19 | Host clients reach Kafka at `localhost:29092`; CI is green on `main` |
| REL-02 | Compose skeleton for the planned core services (TimescaleDB, Flink JM/TM, Prometheus, Grafana), with pinned multi-arch versions, limits and healthchecks per deployment | [deployment](../architecture/deployment.md) | Services in `docker-compose.yml` | REL-01 | Oct 21 | `make up` brings every core service to healthy on Apple Silicon and on x86 |
| REL-03 | Prometheus scrape config and the Kafka consumer-lag exporter | [metrics](../contracts/metrics.md) | Prometheus targets | REL-02 | Oct 30 | Every target in the metrics contract is up |
| REL-04 | Failure scripts for F1 and F2, plus a timing harness (3 runs each) | [test plan](../test-plan.md#failure-scenarios) | `make f1`, `make f2`, timing results | REL-02 | Nov 13 | Detection and recovery times are recorded for 3 runs of each |
| REL-05 | The `comparison` profile, running Spark against `valid-events` | [deployment](../architecture/deployment.md) | Spark service | REL-02 | Nov 16 | `docker compose --profile comparison up` runs the slice |
| REL-06 | Unified bench. Extend `src/tools/baseline-probe/` into `src/tools/bench/`, with one subcommand per `benchmarks.md` row, recording machine info automatically. Re-run on the demo laptop and replace the historical rows. | [benchmarks](../benchmarks.md) | Measured rows | X-01 (L-measure-env sign-off) | Nov 20 | Every cited number has a current row from the demo laptop |
| REL-07 | Profiling run for M7: baseline split by stage, one targeted change, then 3 runs before and 3 after | [test plan](../test-plan.md#profiling-method) | The before/after result | REL-06, X-05 | Nov 20 | M7: the same test, before and after, is reported |
| REL-08 | Demo reliability: demo profile sized with `make mem`, backup video (Nov 30), Dec 4 dry run, release tag (Dec 10) | [L-demo-profile](../decisions/log.md) | Demo kit | X-05 | Nov 30 to Dec 10 | The dry run passes on the second laptop |

## Cross-pod

| id | task | consumes | produces | blocked by | milestone | done when |
|---|---|---|---|---|---|---|
| X-01 | Get the Draft items signed off at the architecture review: ADR-0004, ADR-0009, L-keys, L-measure-env, L-demo-profile (Tamir, Client Liaison) | [decision log](../decisions/log.md) | Updated statuses and a meeting note | — | Oct 16 | Every item is Accepted, or changed, with a dated `docs/meetings/` note |
| X-02 | Settle every contract's open questions and bump each contract to v1 (each producing pod) | [contracts](../contracts/README.md) | Contracts v1 | X-01 | Oct 21 | No contract has an open question that blocks a task |
| X-03 | Thin-slice integration: emulator to live view, end to end. This is the R1/R2 trigger check. | — | A working thin slice | ING-02, ING-04, PRC-02, STO-01, STO-03 | Oct 23 | Events from the emulator appear in the live view. If not, the Plan B in ADR-0006 starts. |
| X-04 | Gate 2 demo: vertical slice with validation, history, setup and the live view | — | Gate 2 | X-03, ING-05, STO-04, STO-07 | Oct 30 | Shown live at Gate 2 |
| X-05 | Core acceptance run: M1–M5 checks on a 30-min `soak-200` run | [test plan](../test-plan.md#acceptance-checks) | Acceptance results | PRC-04, PRC-05, ING-06, STO-05, REL-04 | Nov 13 | All five checks pass. This is the stretch gate. |
| X-06 | Measured improvement (M7) and engine comparison (M6) written up | — | Final report sections | PRC-06, REL-07 | Nov 20 | Both written conclusions are merged |
| X-07 | Expo package: poster, timed 5-minute demo script, reflection | — | Expo materials | X-05 | Dec 4 | Rehearsed at the Gate 3 dry run |
