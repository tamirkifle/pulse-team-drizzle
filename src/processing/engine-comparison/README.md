# Engine comparison: Flink vs Spark Structured Streaming (PRC-06 spike)

**Purpose:** run the same narrow slice on both engines and choose the primary engine on evidence ([ADR-0006](../../../docs/decisions/adr/0006-stream-processing-stack.md), M6). Tracker task PRC-06. Results: [RESULTS.md](RESULTS.md); benchmark rows PRC-06-lat and PRC-06-tput in [docs/benchmarks.md](../../../docs/benchmarks.md).

> **Spike, not the final PRC-06 run.** This is a standalone harness with its own Kafka, run before the pipeline exists. It does not read `valid-events` yet. PRC-06 re-runs the same slice on `valid-events` via the `comparison` Compose profile (REL-05).

## 1. Slice: per-device 1-minute aggregation
ADR-0006 names the comparison slice: the **1-minute average heart rate per device**. This spike computes it plus a few more per-minute fields, so the engines do slightly more work. For every device and every **1-minute tumbling window** (event time, **10 s lateness bound**), both engines output one row:

| Field | Definition |
|---|---|
| `received` | events in the window |
| `late` | events that reached Kafka more than 2 s after their event time |
| `missing` | max(seq) − min(seq) + 1 − received (gaps inside the window) |
| `avg_hr`, `min_hr`, `max_hr` | heart rate over the window |
| `steps` | max − min of `steps_cumulative` (it is cumulative, so it is never summed) |

`rejected` is not part of the slice: rejected events go to the DLQ and never reach `valid-events`.
Identical logic in both engines: `flink/job.sql.template` (Flink SQL) and `spark/job.py` (PySpark).

**This is a benchmark slice only.** In the pipeline, Flink computes no windows: it stores every event in `telemetry`, and `telemetry_1m` is a TimescaleDB continuous aggregate over `telemetry` ([database contract](../../../docs/contracts/database.md), STO-01).

**Differences from the contracts, to fix when moving to `valid-events`:** the harness sends a numeric `ts_ms` (the contract has `ts` as a string), uses 2 partitions (the contract has 3), and has no `source_id` / `run_id`. `late` here means "reached Kafka > 2 s after event time". It is **not** the pipeline's `is_late`: [ADR-0002](../../../docs/decisions/adr/0002-correctness-model.md) sets `is_late` when `ts` is below the watermark (max `ts` seen − 10 s). Both engines use the same definition here, so the comparison is unaffected.

**Events later than the bound:** inside a window aggregation both engines drop an event whose window has already closed, with no error. None occurred in these runs (all injected late events were ≤ 8 s late, and the `late` totals match the injections), so the comparison is unaffected. The pipeline avoids this by design: ADR-0002 stores late events with `is_late` and never drops them, and the continuous aggregate recomputes changed minutes.

## 2. Input (identical for both engines)
| Test | Input | Why |
|---|---|---|
| Latency | **recorded emulator data**: 5 min of soak-200 (54,429 events, `late` injected 20 events every 30 s), replayed into Kafka at the original pace with timestamps shifted to "now". Replayed **twice back to back** (≈ 10 min) because 1-minute windows close only once a minute | realistic arrival pattern, including late events |
| Throughput | **synthetic** topic: 1,000 devices × 3,000 s = 3 M events, ~1 % emitted 5–8 s late, preloaded before the engine starts | soak-200 (~180 ev/s) is too light to show any limit |

For latency, both engines consume the **same replay at the same time** (one producer, two consumers), so the input is identical by construction. Synthetic data stands in for real `valid-events` until the pipeline exists.

## 3. Conditions
- One laptop (16 logical CPUs, 16 GB RAM; Docker Desktop with 8 GB), single Kafka broker (KRaft), 2 partitions
- Each engine capped at **2 CPUs / 2 GB** for its worker: Flink TaskManager (2 slots, parallelism 2) and Spark `local[2]` (shuffle partitions 2, 1 s trigger). The Flink JobManager runs in a separate 1.2 GB container and is reported separately
- Versions: Flink **1.20.0** (`flink:1.20.0-java17`, Kafka connector 3.3.0-1.20, the same as the pipeline image in `infra/flink/Dockerfile`); Spark 3.5.3
- **Both engines do durability work.** Flink checkpoints every **10 s** (default exactly-once barrier alignment, as in the pipeline; file system checkpoint storage on a shared volume) and its Kafka sink is **at-least-once**, as the pipeline needs for restart recovery (F2). Spark writes its offsets and state store to its checkpoint location on every 1 s micro-batch
- Output to a Kafka topic, not the database, so storage cannot be the bottleneck
- First window excluded as warm-up; 3 runs per test, median reported

## 4. Metrics
| Metric | Definition |
|---|---|
| Result delay p50 / p95 | time the minute's row is written to Kafka − window end. The floor is the 10 s lateness bound, so **overhead = delay − 10 s** is the engine's own cost |
| Throughput | steady state: event-seconds closed per wall-second × devices (middle 80 % of output) |
| Resources | CPU % and memory from `docker stats` every 2 s |
| Correctness | both engines produce the same set of (device, minute) rows with identical values in all 7 fields |

## 5. Known differences to report, not hide
- Spark is micro-batch: results are emitted at batch boundaries (1 s trigger), and a window closes one batch after the watermark passes it. Flink processes per event
- Spark throughput test uses `maxOffsetsPerTrigger = 200000` so the backlog is processed in several batches (otherwise one huge batch makes the rate unmeasurable)
- 1-minute windows close all at once for all devices, so each closing is a burst of ~200 rows; delay reflects how fast each engine flushes that burst

## 6. Decision rule
Choose the engine that is **correct** (identical rows) and has the lower p95 overhead and lower CPU at the real workload (soak-200). Throughput only decides if one engine cannot keep up with the target load. A difference of a few seconds in delay matters little for a 1-minute history view, so CPU on one laptop (risk R5) and team skill (risk R1) also count.

## 7. Limits
- No full pipeline yet (no validator, no DB): this compares the engines only
- **No Python per event on either side.** The Flink slice is Flink SQL and the Spark slice uses built-in DataFrame functions, so both run entirely inside the JVM. The pipeline job runs a Python function per event (PyFlink, `flink run -py`), which adds Python–JVM overhead that this spike does not measure. PRC-06 measures Flink the way the pipeline runs it, with Spark matched (Python per event)
- One machine; numbers depend on hardware, so the **ratio** between engines matters more than absolute values
- `missing` only sees gaps inside a window; a dropout crossing a window boundary is split across two rows

## 8. Time-box
First run on Oct 16 (Flink 1.18, no checkpoints; kept in `results/2026-10-16_flink1.18_no-checkpoint/`). Re-run on Oct 20 with Flink 1.20 and checkpoints on, after review; [RESULTS.md](RESULTS.md) reports the Oct 20 runs. Re-run on real `valid-events` once the pipeline exists (PRC-06, due Nov 20). If behind, keep only the latency test.

## Run it
Needs Docker and Git Bash (Windows) or any bash. Uses its own network `bench` and Kafka, separate from the team Compose stack.

```bash
# 1. record the input once (needs an emulator on localhost:9000/9001, e.g. `docker compose up -d emulator`)
mkdir -p data && python record_dataset.py          # 5 min -> data/emulator_soak200.jsonl (git-ignored)
# 2. benchmark
./run_all.sh setup                                  # Kafka, tools image, Flink connector jar, Spark package cache
for r in 1 2 3; do ./run_all.sh latency $r; done    # ~13 min each
for r in 1 2 3; do ./run_all.sh tput $r; done       # ~5 min each
python summarize.py                                 # -> RESULTS.md tables
./run_all.sh teardown
```
The recorded input is not committed (13 MB); re-recording gives a different but equivalent dataset.
