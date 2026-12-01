# M6: engine comparison

**Result so far · 2026-11-16 · M-yiting-2 (not the demo laptop).** Every number here is
a row in [benchmarks](../benchmarks.md#tests); the row id follows each claim. A rerun on
the demo laptop is planned (see [Limits](#limits)).

**Pass criterion** ([test plan](../test-plan.md#m6-engine-comparison)): a written
conclusion that reports delay and throughput on both engines. **Met on M-yiting-2**;
final once the demo-laptop rerun is in.

## Conclusion

On the same work, Flink stored events sooner than Spark, at about the same maximum
rate, with a fraction of the CPU. Both gave exactly the same per-minute results.

- **Delay: the Flink slice is faster.** p95 0.278 s in all 3 runs, against 0.394–0.412 s
  for the Spark slice; p50 0.171–0.172 s against 0.263–0.273 s (PRC-06-pipe-lat).
- **Throughput: about the same.** Reading a 900 s backlog, the Flink slice stored
  2,581–2,857 rows/s and the Spark slice 2,352–2,424 rows/s (PRC-06-pipe-tput). The
  two did not read the same backlog (see [Limits](#limits)), so a gap this small is not
  a clear win.
- **CPU: Flink uses far less.** In the delay window the TaskManager used 12–14 % of a
  core, Spark 80–85 % (PRC-06-pipe-lat).
- **Correctness: identical.** Both slices' per-minute rows matched the Flink pipeline's
  `telemetry_1m` row for row: 55,101 rows for Spark and 47,985 for the Flink slice,
  0 on one side only, 0 differ (PRC-06-pipe-ok).
- **The pipeline job is the slowest, because it does more.** The Flink pipeline had a
  p95 of 0.529–0.537 s and stored 1,030–1,320 rows/s (PRC-06-pipe-lat, -tput). It also
  runs the quality rule and writes `device_state` and `quality_events`. The gap to the
  Flink slice is the cost of that work, not of the engine.

This supports [ADR-0006](../decisions/adr/0006-stream-processing-stack.md)'s choice of
Flink as the primary engine (Accepted · partner 2026-10-15). It does not change it.

## Method

The method was agreed on #20 ([L-comparison-late](../decisions/log.md), Draft), for
the slice approved on Oct 15 ([L-comparison](../decisions/log.md), Accepted · partner
2026-10-15): the 1-minute average heart rate per device, from `valid-events`.

**Three jobs, two engines** ([test plan](../test-plan.md#engine-comparison)):

| Job | What it does per event | Where the minute is computed |
|---|---|---|
| Flink pipeline (`thin_slice.py`) | parse, the quality rule, upsert `telemetry`, `device_state`, `quality_events` | `telemetry_1m` |
| Spark slice (`spark_slice.py`) | parse, upsert `telemetry_spark` | `telemetry_spark_1m` |
| Flink slice (`flink_slice.py`) | parse, upsert `telemetry_flink` | `telemetry_flink_1m` |

**The Spark slice against the Flink slice is the fair comparison:** the same work, the
same table shape, key and upsert. The Flink slice keeps every pipeline setting
(parallelism 1, the parser, the JDBC sink, the flush and checkpoint settings).

- **One engine at a time** (risk R5), on the full stack, `soak-200`. Spark had 2 CPU and
  2 GB, the TaskManager 2 CPU and 1,280 MB, TimescaleDB 1 CPU and 512 MB.
- **Delay** is `stored_at − validated_at` per row, the store stage of the metrics
  contract: from the validator's write to `valid-events` to the stored row. 3 runs per
  job, each a fresh run, a 60 s warm-up and a 600 s window.
- **Throughput** is rows stored per second while reading a preloaded 900 s backlog,
  over the middle 80 % of the rows by `stored_at`. 3 runs per job.
- **Correctness** compares each slice's per-minute table with `telemetry_1m` after
  both are refreshed, leaving out the last 2 minutes.

`make comparison-bench` (`src/processing/comparison/bench.sh`) ran all of it; the
results are in `src/processing/comparison/results/2026-11-17T0331/`.

## Delay (PRC-06-pipe-lat)

p50 / p95 / max per run, in seconds; CPU of the engine's container over the window.

| Job | Run 1 | Run 2 | Run 3 | Engine CPU |
|---|---|---|---|---|
| **Flink slice** | 0.172 / **0.278** / 0.438 | 0.171 / **0.278** / 0.422 | 0.171 / **0.278** / 0.344 | 12–14 % |
| **Spark slice** | 0.273 / **0.412** / 1.881 | 0.273 / **0.410** / 1.426 | 0.263 / **0.394** / 0.739 | 80–85 % |
| Flink pipeline | 0.363 / 0.529 / 0.887 | 0.367 / 0.531 / 0.860 | 0.369 / 0.537 / 0.876 | 72–73 % |

Each window held 113,313–114,458 rows.

## Throughput (PRC-06-pipe-tput)

Rows stored per second, 3 runs. Every backlog was read in full (169,649–169,975 rows).

| Job | Run 1 | Run 2 | Run 3 |
|---|---|---|---|
| **Flink slice** | 2,581 | 2,857 | 2,608 |
| **Spark slice** | 2,424 | 2,352 | 2,368 |
| Flink pipeline | 1,030 | 1,320 | 1,065 |

The Flink pipeline and the Spark slice read the same backlog in each run. The Flink
slice read a backlog of its own, built the same way.

## Correctness (PRC-06-pipe-ok)

| Against `telemetry_1m` | Minute rows | On one side only | Differ |
|---|---|---|---|
| Spark slice (9 runs) | 55,101 | 0 | 0 |
| Flink slice (6 runs) | 47,985 | 0 | 0 |

## Limits

- **Not the demo laptop.** The runs are on M-yiting-2, not M-tamir. The docs cite the
  demo laptop's rows ([L-measure-env](../decisions/log.md),
  [L-demo-laptop](../decisions/log.md), both Draft), so this result is final only after
  the rerun there (benchmarks, "M6": rerun planned).
- **`FLUSH_MS` was 200 ms.** The run used commit `593309a`, where both Flink jobs'
  sinks flush every 200 ms. M7 changed the default to 50 ms (REL-07-flush, #101), so a
  rerun would run both Flink jobs at 50 ms. Spark has no
  such setting, so a rerun may change the Flink numbers but not Spark's.
- **The working tree was not clean.** `meta.txt` records `593309a (dirty)`, so the run's
  code is not exactly that commit.
- **The input rate is not explained.** Each 900 s backlog held about 169,800 rows, about
  189 rows/s, while the test plan cites about 143 ev/s delivered at `soak-200` (T01, on
  another machine). The cause is not known ([test plan](../test-plan.md#m6-engine-comparison)).
- **The two slices' throughput used different backlogs**, of the same length but not the
  same events.
- **Each engine has a batch setting of its own.** Spark read at most 10,000 offsets per
  micro-batch in the throughput test; the Flink sinks write at most 1,000 rows per
  flush. Neither was tuned for this comparison.
- **Engine plus database, not the engine alone.** Delay and throughput include the JDBC
  write into TimescaleDB, as the pipeline does it. In the throughput test the database
  may have set the limit for the Flink slice rather than Flink itself; the CPU of every
  container per run is in `src/processing/comparison/results/2026-11-17T0331/tput.tsv`,
  and it is not in a benchmarks row.
- **This is not the October spike** (PRC-06-lat, PRC-06-tput), which ran JVM-only
  windowed jobs on a Kafka of its own. The two are not compared.

## Rows

| id | what |
|---|---|
| PRC-06-pipe-lat | Delay and CPU of the three jobs, 3 runs each |
| PRC-06-pipe-tput | Backlog throughput of the three jobs, 3 runs each |
| PRC-06-pipe-ok | Per-minute rows of both slices against `telemetry_1m` |
