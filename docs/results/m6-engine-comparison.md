# M6: engine comparison

**Result · 2026-11-20 · demo laptop (M-tamir).** Every number here is a row in
[benchmarks](../benchmarks.md#tests); the row id follows each claim. An earlier run on
another laptop agrees on every measure (see [A second machine](#a-second-machine)).

**Pass criterion** ([test plan](../test-plan.md#m6-engine-comparison)): a written
conclusion that reports delay and throughput on both engines. **Met.**

## Conclusion

On the same work, Flink stored events a little sooner than Spark, much more steadily,
at a slightly higher rate, and with about a sixth of the CPU. Both gave exactly the
same per-minute results.

- **Delay: Flink is slightly lower and much steadier.** p95 0.278 s in all 3 runs,
  against 0.289–0.301 s for the Spark slice; p50 0.171–0.172 s against 0.192–0.199 s.
  The largest delay was 0.33–0.38 s, against 0.58–0.96 s (REL-06-M6lat).
- **CPU: Flink uses far less.** In the delay window the TaskManager used 11–12 % of a
  core, Spark 70–72 % (REL-06-M6lat).
- **Throughput: a small edge to Flink.** Reading a 900 s backlog, the Flink slice
  stored 6,680–7,127 rows/s and the Spark slice 6,103–6,304 rows/s, about 10 % more
  (REL-06-M6tput). The second machine showed the same gap. With 3 runs each, not
  interleaved, this is a small edge, not a clear win.
- **Correctness: identical.** Both slices' per-minute rows matched the Flink pipeline's
  `telemetry_1m` row for row: 45,420 rows for Spark and 32,645 for the Flink slice,
  0 on one side only, 0 differ (REL-06-M6ok).
- **The pipeline job is the slowest, because it does more.** The Flink pipeline had a
  p95 of 0.407–0.415 s and stored 2,209–2,775 rows/s (REL-06-M6lat, -M6tput). It also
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
(parallelism 1, the parser, the JDBC sink, the flush and checkpoint settings). The two
slices write to the database in different ways (see [Limits](#limits)).

- **One engine at a time** (risk R5), on the full stack, `soak-200`. Spark had 2 CPU and
  2 GB, the TaskManager 2 CPU and 1,280 MB, TimescaleDB 1 CPU and 512 MB.
- **Delay** is `stored_at − validated_at` per row, the store stage of the metrics
  contract: from the validator's write to `valid-events` to the stored row. 3 runs per
  job, each a fresh run, a 60 s warm-up and a 600 s window.
- **Throughput** is rows stored per second while reading a preloaded 900 s backlog,
  over the middle 80 % of the rows by `stored_at`. 3 runs per job.
- **Correctness** compares each slice's per-minute table with `telemetry_1m` after
  both are refreshed, leaving out the last 2 minutes.

`make comparison-bench` (`src/processing/comparison/bench.sh`) ran all of it on
`9784d67`, with `FLUSH_MS` 200 (as on the second machine; the default is 50 since
REL-07-flush), in compose project `pulse-bench` from empty volumes, on Nov 20 from
04:11 to 07:48 PST. The results are in
`src/processing/comparison/results/2026-11-20T1211/` (the folder name is UTC);
`meta.txt` records the machine and `FLUSH_MS`.

## Delay (REL-06-M6lat)

p50 / p95 / max per run, in seconds; CPU of the engine's container and of TimescaleDB
over the window.

| Job | Run 1 | Run 2 | Run 3 | Engine CPU | TimescaleDB CPU |
|---|---|---|---|---|---|
| **Flink slice** | 0.171 / **0.278** / 0.333 | 0.172 / **0.278** / 0.344 | 0.172 / **0.278** / 0.381 | 11–12 % | 6 % |
| **Spark slice** | 0.192 / **0.289** / 0.583 | 0.199 / **0.301** / 0.958 | 0.195 / **0.300** / 0.728 | 70–72 % | 18 % |
| Flink pipeline | 0.283 / 0.409 / 0.561 | 0.284 / 0.407 / 0.548 | 0.288 / 0.415 / 0.633 | 40–42 % | 4 % |

Each window held 97,576–100,387 rows.

## Throughput (REL-06-M6tput)

Rows stored per second, 3 runs; CPU of the engine's container and of TimescaleDB.

| Job | Run 1 | Run 2 | Run 3 | Engine CPU | TimescaleDB CPU |
|---|---|---|---|---|---|
| **Flink slice** | 7,127 | 6,943 | 6,680 | 20–21 % | 60–66 % |
| **Spark slice** | 6,276 | 6,304 | 6,103 | 85–112 % | 55–63 % |
| Flink pipeline | 2,775 | 2,345 | 2,209 | 51–54 % | 24–26 % |

Every backlog was read in full. The Flink pipeline and the Spark slice read the same
backlog in each run (135,392–135,835 rows). The Flink slice read a backlog of its own,
built the same way (140,422–143,049 rows).

## Correctness (REL-06-M6ok)

| Against `telemetry_1m` | Runs | Minute rows | On one side only | Differ |
|---|---|---|---|---|
| Spark slice | 9 | 45,420 | 0 | 0 |
| Flink slice | 6 | 32,645 | 0 | 0 |

The Spark slice runs beside the pipeline in 9 runs: the 3 Flink-pipeline and the 3
Spark delay runs, and the 3 throughput runs they share. The Flink slice is compared on
its own 6 runs (3 delay, 3 throughput).

## A second machine

The same method ran on Nov 16 on Yiting's laptop (M-yiting-2: Windows 11, WSL 2, a
16-CPU Docker VM), on `593309a` with uncommitted changes, also at `FLUSH_MS` 200
(PRC-06-pipe-lat, -tput, -ok).

- **The same result on every measure.** Flink slice p95 0.278 s, against 0.394–0.412 s
  for the Spark slice; CPU 12–14 % against 80–85 %; throughput 2,581–2,857 against
  2,352–2,424 rows/s, again about 10 % more; 0 on one side only and 0 differ.
- **What differed is the size of the numbers.** Spark's delay was higher there
  (p95 0.39–0.41 s, here 0.29–0.30 s), and so was the pipeline's (0.53 s, here
  0.41 s). Throughput was about 2.6 times lower for both slices and 2.2 times lower for
  the pipeline. Compare the engines within one machine, not across machines.

## Limits

- **The 200 ms flush works against Flink.** Both Flink jobs' sinks wait up to 200 ms
  before they write; Spark has no trigger interval, so its next micro-batch starts as
  soon as the last one is stored. At the default 50 ms (REL-07-flush cut the pipeline's
  end-to-end p95 by 27 %), the Flink delays should fall and Spark's should not change.
  That was not measured for the slices.
- **The two slices write differently.** The Spark slice sends each partition's rows
  with `executemany` and commits once per partition per micro-batch. The Flink slice
  uses the pipeline's JDBC sink, which batches up to 1,000 rows per flush. In the delay
  window TimescaleDB used 18 % of a core with Spark and 6 % with the Flink slice
  (REL-06-M6lat), so part of the CPU and delay gap comes from the write path, not the
  engine.
- **The throughput is not each engine's maximum.** No container was at its CPU limit
  (REL-06-M6tput), so the figure measures this setup end to end: the batch settings,
  the write path and the database. The harness also polls the database during the read,
  for both engines.
- **The two slices' throughput used different backlogs**, of the same length but not the
  same events.
- **Each engine has a batch setting of its own.** Spark read at most 10,000 offsets per
  micro-batch, in both tests; the Flink sinks write at most 1,000 rows per flush.
  Neither was tuned for this comparison.
- **The laptop was not idle all the time.** `host-load.log` in the results folder has
  the host's CPU idle every 60 s: 63–81 % idle (median per engine), with two samples
  at 22–27 % in Spark slice run 2. That run's p95 matches runs 1 and 3, but its max
  (0.958 s) is the highest of all runs. The log does not show whether Spark itself or
  another process used the CPU (REL-06-M6lat).
- **The delivered rate depends on the machine.** Each 600 s window here held
  97,576–100,387 rows, about 163–167 rows/s (REL-06-M6lat); on M-yiting-2 a 900 s
  backlog held about 189 rows/s (PRC-06-pipe-tput), and T01 measured about 143 ev/s on
  M2. The emulator is the same; why its rate differs between machines was not
  investigated.
- **This is not the October spike** (PRC-06-lat, PRC-06-tput), which ran JVM-only
  windowed jobs on a Kafka of its own. The two are not compared.

## Rows

| id | what |
|---|---|
| REL-06-M6lat | Delay and CPU of the three jobs, 3 runs each, on the demo laptop |
| REL-06-M6tput | Backlog throughput of the three jobs, 3 runs each, on the demo laptop |
| REL-06-M6ok | Per-minute rows of both slices against `telemetry_1m`, on the demo laptop |
| PRC-06-pipe-lat, -tput, -ok | The same three on M-yiting-2 (the second machine) |
