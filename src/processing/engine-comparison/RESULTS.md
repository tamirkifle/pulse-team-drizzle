# Flink vs Spark: per-device 1-minute slice

**Machine M5, 2026-10-16. Benchmark rows [T42–T43](../../../docs/benchmarks.md#tests).** Spike before the pipeline exists; see [README.md](README.md). Latency runs 1–3 were the benchmark; run 4 was the human verification re-run (Yiting) and is included, not dropped.

<!-- tables:start -->
Method, inputs and conditions: see [README.md](README.md). Values are the **median of 4 latency runs and 3 throughput runs**. Worker caps: 2 CPUs / 2 GB per engine. CPU % is of one core (200 % = both cores busy).

## Latency (recorded emulator data at soak-200 pace, 1-min windows, 10 s lateness bound)

| Engine | delay p50 | delay p95 | engine overhead p95 (delay − 10 s) | delay max | windows scored |
|---|---|---|---|---|---|
| Flink | 10.27 s | 10.8 s | 0.81 s | 10.82 s | 2000 |
| Spark | 12.43 s | 12.84 s | 2.83 s | 12.91 s | 2000 |

Per run (p95 s): flink 11.06, 10.39, 10.55, 11.31; spark 12.9, 12.67, 12.77, 23.75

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
| spk | Spark local[2] (driver + worker) | 104 % / 1322 MiB | 89 % / 1077 MiB |

## Correctness (latency runs: same input → same rows?)

| Run | rows Flink / Spark | compared (inner) | only in one | mismatching values (all 7 fields) | received / late / missing in compared rows |
|---|---|---|---|---|---|
| 1 | 2200 / 2200 | 1800 | 0 / 0 | 0 | 97,874 / 340 / 2000 |
| 2 | 2200 / 2200 | 1800 | 0 / 0 | 0 | 97,900 / 340 / 2000 |
| 3 | 2200 / 2200 | 1800 | 0 / 0 | 0 | 97,873 / 340 / 2000 |
| 4 | 2200 / 2200 | 1800 | 0 / 0 | 0 | 97,875 / 340 / 2000 |
<!-- tables:end -->

## Reading the numbers
- **Delay floor is the 10 s lateness bound**, not the engine: a minute can only close 10 s after it ends. The engine's own cost is the part above 10 s: **Flink ≈ 0.81 s, Spark ≈ 2.83 s** (median p95 over 4 runs). Spark's extra ≈ 2 s comes from micro-batching (1 s trigger; a window closes one batch after the watermark passes it). Each minute closes for all 200 devices at once, so this is also how fast each engine flushes a 200-row burst.
- **Run 4: one Spark stall.** In one of the 11 minutes (21:37:00) Spark's rows came out 23.4–24.0 s after the window end, about 11 s later than its other minutes (11.5–14.1 s). In the same minute Flink was only slightly slower (10.6–11.4 s vs 10.1–10.6 s), so the laptop was briefly busier. Because one minute is 200 rows (10 % of the scored rows), this one stall sets Spark's p95 for that run (23.75 s). Runs 1–3 had no stall. Spark's worker also hit > 200 % CPU (both cores full) several times in run 4, so it has little headroom at this load.
- **Throughput:** Flink ≈ **1.8×** Spark (152k vs 84k ev/s). Neither worker used both of its 2 cores, so part of the limit may be the 2-partition Kafka source / JSON parsing; the ratio is more meaningful than the absolute values. Spark's figure also depends on `maxOffsetsPerTrigger` (200 000). Both are far above the target load (soak-200 ≈ 180 ev/s; 500-device stretch ≈ 410 ev/s).
- **CPU at the real workload (soak-200):** Flink worker ≈ **17 %** of a core vs Spark ≈ **104 %** (~6×): Spark runs a micro-batch every second even with little data. This matters for risk R5 (one 16 GB laptop must run the full stack).
- **Memory:** Flink TaskManager + JobManager ≈ 1.2 GB; Spark ≈ 1.1–1.3 GB. Similar.
- **Correctness:** all 7 fields identical in every compared row in all 4 runs (1,800 inner rows per run). `late` = 340 in the compared rows (180 injected per pass × 2, minus those in the excluded first/last minute).
- **`missing` = 2,000 is a replay artefact, not data loss:** the second replay pass continues each device's seq after the first pass, which leaves a ~10-seq gap per device at the join (200 devices × 10). Both engines report the same 2,000, which shows they compute gaps identically.

## Recommendation
**Use Flink as the primary engine** (ADR-0006). On identical input it produced identical rows, with lower engine overhead (0.81 s vs 2.83 s p95), ~1.8× the throughput, ~6× less CPU at the real workload, and a steadier tail (run 4). The Flink job is one Flink SQL statement (~40 lines), which also lowers the learning-curve risk (R1). The 2 s delay difference alone would not decide it (in the pipeline `telemetry_1m` comes from the database, not from an engine window); the CPU difference on one laptop is the stronger reason.

**Revisit trigger:** re-run on real `valid-events` once the pipeline exists (PRC-06, Nov 20). Change the decision only if Flink loses its CPU or overhead advantage in the full pipeline.

## Limits
**Late events beyond the 10 s bound were not tested:** the test data only has events up to ~8 s late. Both engines drop events later than the bound from a closed window silently (Flink window TVF, Spark append mode). This only affects the benchmark slice: in the pipeline Flink stores every event in `telemetry` with `is_late` (ADR-0002) and `telemetry_1m` is a continuous aggregate over it (database contract). That path is tested separately (tracker T25). Single laptop; engines only (no validator, no DB); synthetic data for throughput; Spark tuned with shuffle partitions = 2 (default 200 would be much slower) and a 1 s trigger. `missing` only sees gaps inside a window. Throughput was run 3 times; only latency got the 4th (verification) run. Scripts: `run_all.sh`, `tools/bench.py`, `flink/job.sql.template`, `spark/job.py`, `summarize.py`. AI-assisted; see AI_USE.md.
