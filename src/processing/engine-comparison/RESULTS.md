# Flink vs Spark: per-device 1-minute slice

**Machine M-yiting, 2026-10-20. Benchmark rows [PRC-06-lat and PRC-06-tput](../../../docs/benchmarks.md#tests).** Spike before the pipeline exists; see [README.md](README.md). Flink 1.20.0 with checkpoints every 10 s (default exactly-once barrier alignment, as in the pipeline) and an at-least-once sink; Spark 3.5.3 with its checkpoint location written every micro-batch. So both engines do durability work.

The first run (Oct 16: Flink 1.18, **no** Flink checkpoints, sink without delivery guarantee; 4 latency runs including Yiting's verification run 4) is kept in [`results/2026-10-16_flink1.18_no-checkpoint/`](results/2026-10-16_flink1.18_no-checkpoint/). Review pointed out that it let Flink skip the durability work Spark was doing, so the tables below are the Oct 20 re-run only.

<!-- tables:start -->
Method, inputs and conditions: see [README.md](README.md). Values are the **median of 3 latency runs and 3 throughput runs**. Worker caps: 2 CPUs / 2 GB per engine. CPU % is of one core (200 % = both cores busy).

## Latency (recorded emulator data at soak-200 pace, 1-min windows, 10 s lateness bound)

| Engine | delay p50 | delay p95 | engine overhead p95 (delay − 10 s) | delay max | windows scored |
|---|---|---|---|---|---|
| Flink | 10.22 s | 10.95 s | 0.95 s | 10.96 s | 2000 |
| Spark | 12.4 s | 12.81 s | 2.81 s | 12.88 s | 2000 |

Per run (p95 s): flink 11.09, 10.86, 10.95; spark 13.01, 12.81, 12.79

## Throughput (synthetic: 1,000 devices × 3,000 s = 3 M events, preloaded)

| Engine | sustained throughput | per run |
|---|---|---|
| Flink | 145,831 ev/s | 140,443, 145,831, 147,352 |
| Spark | 82,669 ev/s | 83,162, 79,175, 82,669 |

## Resources (docker stats, busy samples)

| Container | role | latency test: avg CPU / peak mem | throughput test: avg CPU / peak mem |
|---|---|---|---|
| ftm | Flink TaskManager (worker) | 17 % / 732 MiB | 78 % / 771 MiB |
| fjm | Flink JobManager | 4 % / 405 MiB | 6 % / 414 MiB |
| spk | Spark local[2] (driver + worker) | 99 % / 1349 MiB | 93 % / 1137 MiB |

## Correctness (latency runs: same input → same rows?)

| Run | rows Flink / Spark | compared (inner) | only in one | mismatching values (all 7 fields) | received / late / missing in compared rows |
|---|---|---|---|---|---|
| 1 | 2200 / 2200 | 1800 | 0 / 0 | 0 | 97,888 / 340 / 2000 |
| 2 | 2200 / 2200 | 1800 | 0 / 0 | 0 | 97,881 / 340 / 2000 |
| 3 | 2200 / 2200 | 1800 | 0 / 0 | 0 | 97,900 / 340 / 2000 |
<!-- tables:end -->

## Reading the numbers
- **"Windows scored: 2000" is not 2,000 independent samples.** It counts rows: each run scores 10 window closings (minutes) of 200 rows each, one per device, emitted at almost the same moment. So p95 is set by the worst one or two minutes of the run: in every run here it falls inside the worst minute.
- **Delay floor is the 10 s lateness bound**, not the engine: a minute can only close 10 s after it ends. The engine's own cost is the part above 10 s: **Flink ≈ 0.95 s, Spark ≈ 2.8 s** (median p95 over 3 runs). Spark's extra ≈ 2 s comes from micro-batching (1 s trigger; a window closes one batch after the watermark passes it). This is also how fast each engine flushes a 200-row burst. No stall in any of the 3 runs (the Oct 16 run 4 had one Spark stall of ≈ 11 s for one minute; see the archived results).
- **Checkpoints cost Flink little here:** overhead p95 0.95 s vs 0.81 s on Oct 16 without checkpoints, worker CPU 17 % in both. A 10 s checkpoint of this small state (≈ 200 open windows) is cheap. Absolute CPU varies between days on this laptop, so compare engines within one run.
- **Throughput:** Flink ≈ **1.8×** Spark (146k vs 83k ev/s). Neither worker used both of its 2 cores, so part of the limit may be the 2-partition Kafka source / JSON parsing; the ratio is more meaningful than the absolute values. Spark's figure also depends on `maxOffsetsPerTrigger` (200 000). Both are far above the target load (soak-200 ≈ 180 ev/s; 500-device stretch ≈ 410 ev/s).
- **CPU at the real workload (soak-200):** Flink worker ≈ **17 %** of a core vs Spark ≈ **99 %** (~6×, in every run): Spark runs a micro-batch every second even with little data, and its worker still hit > 200 % (both cores full) in short bursts in every run. This matters for risk R5 (one 16 GB laptop must run the full stack).
- **Memory:** Flink TaskManager + JobManager ≈ 1.1 GB; Spark ≈ 1.1–1.3 GB. Similar.
- **Correctness:** all 7 fields identical in every compared row in all 3 runs (1,800 inner rows per run). `late` = 340 in the compared rows (180 injected per pass × 2, minus those in the excluded first/last minute).
- **`missing` = 2,000 is a replay artefact, not data loss:** the second replay pass continues each device's seq after the first pass, which leaves a ~10-seq gap per device at the join (200 devices × 10). Both engines report the same 2,000, which shows they compute gaps identically.

## Recommendation
**Use Flink as the primary engine** (ADR-0006), for this slice as measured: JVM-only jobs (Flink SQL, Spark built-in functions), with both engines checkpointing. On identical input it produced identical rows, with lower engine overhead (0.95 s vs 2.8 s p95), ~1.8× the throughput and ~6× less CPU at the real workload. The 2 s delay difference alone would not decide it (in the pipeline `telemetry_1m` comes from the database, not from an engine window); the CPU difference on one laptop is the stronger reason.

This does not yet show how the engines compare with a **Python function per event**, which is how the pipeline job runs (see Limits).

**Revisit trigger:** re-run on real `valid-events` once the pipeline exists (PRC-06, Nov 20), with Flink run the way the pipeline runs it (PyFlink, Python per event) and Spark matched. Change the decision only if Flink loses its CPU or overhead advantage there.

## Limits
**No Python per event on either side.** The Flink slice is Flink SQL and the Spark slice uses built-in DataFrame functions, so both run entirely inside the JVM. The pipeline job runs a Python function per event (PyFlink, `flink run -py`), whose Python–JVM overhead this spike does not measure. The CPU and throughput figures may change a lot once Python runs per event, for either engine.

**Late events beyond the 10 s bound were not tested:** the test data only has events up to ~8 s late. Both engines drop events later than the bound from a closed window silently (Flink window TVF, Spark append mode). This only affects the benchmark slice: in the pipeline Flink stores every event in `telemetry` with `is_late` (ADR-0002) and `telemetry_1m` is a continuous aggregate over it (database contract). That path is tested separately (tracker PRC-08). Single laptop; engines only (no validator, no DB); synthetic data for throughput; Spark tuned with shuffle partitions = 2 (default 200 would be much slower) and a 1 s trigger. `missing` only sees gaps inside a window. 3 runs per test, all on one day; absolute CPU varies between days on the same laptop. Scripts: `run_all.sh`, `tools/bench.py`, `flink/job.sql.template`, `spark/job.py`, `summarize.py`. AI-assisted; see AI_USE.md.
