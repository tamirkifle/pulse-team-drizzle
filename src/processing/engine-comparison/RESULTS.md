# Flink vs Spark: per-minute aggregation (historical question)

**Machine M5, 2026-10-16. Benchmark rows [T42–T43](../../../docs/benchmarks.md#tests).** Spike before the pipeline exists; see [README.md](README.md).

Method, inputs and conditions: see [PLAN.md](PLAN.md). Values are the **median of 3 latency runs and 3 throughput runs**. Worker caps: 2 CPUs / 2 GB per engine. CPU % is of one core (200 % = both cores busy).

## Latency (recorded emulator data at soak-200 pace, 1-min windows, 10 s lateness bound)

| Engine | delay p50 | delay p95 | engine overhead p95 (delay − 10 s) | delay max | windows scored |
|---|---|---|---|---|---|
| Flink | 10.26 s | 10.55 s | 0.55 s | 10.56 s | 2000 |
| Spark | 12.41 s | 12.77 s | 2.77 s | 12.85 s | 2000 |

Per run (p95 s): flink 11.06, 10.39, 10.55; spark 12.9, 12.67, 12.77

## Throughput (synthetic: 1,000 devices × 3,000 s = 3 M events, preloaded)

| Engine | sustained throughput | per run |
|---|---|---|
| Flink | 151,857 ev/s | 151,265, 153,342, 151,857 |
| Spark | 84,393 ev/s | 86,599, 79,051, 84,393 |

## Resources (docker stats, busy samples)

| Container | role | latency test: avg CPU / peak mem | throughput test: avg CPU / peak mem |
|---|---|---|---|
| ftm | Flink TaskManager (worker) | 17 % / 758 MiB | 69 % / 832 MiB |
| fjm | Flink JobManager | 3 % / 474 MiB | 4 % / 419 MiB |
| spk | Spark local[2] (driver + worker) | 102 % / 1322 MiB | 89 % / 1077 MiB |

## Correctness (latency runs: same input → same rows?)

| Run | rows Flink / Spark | compared (inner) | only in one | mismatching values (all 7 fields) | received / late / missing in compared rows |
|---|---|---|---|---|---|
| 1 | 2200 / 2200 | 1800 | 0 / 0 | 0 | 97,874 / 340 / 2000 |
| 2 | 2200 / 2200 | 1800 | 0 / 0 | 0 | 97,900 / 340 / 2000 |
| 3 | 2200 / 2200 | 1800 | 0 / 0 | 0 | 97,873 / 340 / 2000 |

## Reading the numbers
- **Delay floor is the 10 s lateness bound**, not the engine: a minute can only close 10 s after it ends. The engine's own cost is the part above 10 s: **Flink ≈ 0.55 s, Spark ≈ 2.77 s** (p95). Spark's extra ≈ 2 s comes from micro-batching (1 s trigger; a window closes one batch after the watermark passes it). Each minute closes for all 200 devices at once, so this is also how fast each engine flushes a 200-row burst.
- **Throughput:** Flink ≈ **1.8×** Spark (152k vs 84k ev/s). Neither worker used both of its 2 cores, so part of the limit may be the 2-partition Kafka source / JSON parsing; the ratio is more meaningful than the absolute values. Spark's figure also depends on `maxOffsetsPerTrigger` (200 000). Both are far above the target load (soak-200 ≈ 180 ev/s; 500-device stretch ≈ 410 ev/s).
- **CPU at the real workload (soak-200):** Flink worker ≈ **17 %** of a core vs Spark ≈ **102 %** (~6×): Spark runs a micro-batch every second even with little data. This matters for risk R5 (one laptop must run the full stack) (whole stack on one 16 GB laptop).
- **Memory:** Flink TaskManager + JobManager ≈ 1.2 GB; Spark ≈ 1.1–1.3 GB. Similar.
- **Correctness:** all 7 fields identical in every compared row in all 3 runs (1,800 inner rows per run). `late` = 340 in the compared rows (180 injected per pass × 2, minus those in the excluded first/last minute).
- **`missing` = 2,000 is a replay artefact, not data loss:** the second replay pass continues each device's seq after the first pass, which leaves a ~10-seq gap per device at the join (200 devices × 10). Both engines report the same 2,000, which shows they compute gaps identically.

## Recommendation
**Use Flink** for the per-minute aggregation (and as the primary engine). On identical input it produced identical rows, with lower engine overhead (0.55 s vs 2.77 s p95), ~1.8× the throughput, and ~6× less CPU at the real workload. The Flink job is one Flink SQL statement (~40 lines), which also lowers the learning-curve risk (R1). For a 1-minute history view a 2 s difference in delay alone would not decide it; the CPU difference on one laptop is the stronger reason.

**Revisit trigger:** re-run on real `valid-events` once the pipeline exists (PRC-06, Nov 20). Change the decision only if Flink loses its CPU or overhead advantage in the full pipeline.

## Limits
**Late events beyond the 10 s bound were not tested:** the test data only has events up to ~8 s late. Both engines drop events later than the bound from the window silently (Flink window TVF, Spark append mode), so in the real pipeline they need another path (e.g. a TimescaleDB continuous aggregate over telemetry, or a side output). Single laptop; engines only (no validator, no DB); synthetic data for throughput; Spark tuned with shuffle partitions = 2 (default 200 would be much slower) and a 1 s trigger. `missing` only sees gaps inside a window. Scripts: `run_all.sh`, `tools/bench.py`, `flink/job.sql.template`, `spark/job.py`, `summarize.py`. AI-assisted; see AI_USE.md.
