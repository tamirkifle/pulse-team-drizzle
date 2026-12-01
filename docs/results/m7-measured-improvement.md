# M7: measured improvement

**Result · 2026-11-18 · demo laptop (M-tamir).** Every number here is a row in
[benchmarks](../benchmarks.md#tests); the row id follows each claim.

**Pass criterion** ([test plan](../test-plan.md#m7-measured-improvement)): one
bottleneck changed, and the same test reported before and after. **Met.**

## Conclusion

The JDBC sinks' time flush (`FLUSH_MS`) was the largest timer on the store path. We
changed it from 200 ms to 50 ms, and nothing else.

- **End-to-end p95 fell from 0.419 s to 0.305 s (−27 %)** at `soak-200`, the median
  of 3 runs each way. The before and after ranges do not overlap (REL-07-flush).
- **It cost nothing we could see at this load:** the same throughput, CPU and memory.
  The database makes about twice as many commits for the same rows (REL-07-flush).
- **At `soak-200`, the cost grows with Flink parallelism.** Each extra commit costs
  about 0.35 ms of database CPU, and the connection limit stops the job scaling out
  before that cost matters (REL-07-flushcost). Other event rates were not measured.
- **The core checks still pass with 50 ms:** M1 with 0 unexplained (REL-07-M1), and F2
  with 0 missing and 0 stored twice (REL-07-F2, REL-06-F2).

## Method

The profiling method ([L-profiling](../decisions/log.md), Accepted · partner
2026-10-15): baseline, profile, fix the stage with the largest share of the p95, then
run the same test 3 times before and 3 times after.

Every run is a 30-min `soak-200` on the full core stack, on the demo laptop, in a
compose project of its own, from empty volumes (`make bench ARGS="soak --fresh"`). The
result file records the machine, the commit and the Flink job's settings.

## Steps 1 and 2: baseline and profile (REL-07-base)

- **The store stage is 98 % of the p95** (0.406 of 0.413 s): Kafka `valid-events`,
  Flink, and the JDBC write. Ingest and validate take a few milliseconds.
- **The store stage is waiting, not working.**
  - Flink's busiest task is busy 363 ms/s and never backpressured.
  - The database spends about 0.15 ms per event.
  - In the PyFlink worker, 5.2 % of the samples are in our code; the rest is waiting.
- **The timers on the store path add up to about the p95:**
  - a 50 ms PyFlink bundle before and after the keyBy
  - Flink's 100 ms network buffer timeout
  - the sinks' 200 ms time flush (`FLUSH_MS`), the largest

## Step 3: the change

`FLUSH_MS`, 200 → 50 ms. It is now a Compose setting (default 50).
`FLUSH_MS=200 make up` runs the old value.

- 50 ms is still a flush on time, as [ADR-0003](../decisions/adr/0003-storage-and-freshness.md)
  requires (Accepted · partner 2026-10-15), and inside PRC-02's ≤ 200 ms.
- A sink still flushes at 1,000 rows or on a checkpoint, whichever comes first.
  Delivery stays at-least-once, and the upserts absorb a re-delivered event.

## Step 4: before and after (REL-07-flush)

Median (min to max) of 3 runs each, all on the same commit; only `FLUSH_MS` differs.

| | 200 ms | 50 ms | change |
|---|---|---|---|
| **End to end p95** | **0.419 (0.413–0.421) s** | **0.305 (0.303–0.306) s** | **−27 %** |
| End to end p50 / p99 | 0.292 / 0.466 s | 0.217 / 0.346 s | −26 % |
| Store p95 | 0.412 s | 0.299 s | −27 % |
| Stored ev/s | 167.1 | 167.4 | none |
| TaskManager / TimescaleDB CPU | 45.7 / 7.0 % | 44.1 / 6.0 % | within noise |
| Stack memory | 2,790 MiB | 2,785 MiB | none |
| Database commits/s (all clients) | 11.2 | 20.8 | +86 % |
| WAL syncs/s | 10.2 | 19.8 | +94 % |

**Which runs count.** We ran 5 pairs, interleaved before and after. A run counts only
if its ingest and validate p99 are inside the other runs' range. `FLUSH_MS` cannot
affect those stages, so a run outside the range was slowed by the laptop, not by the
change. Pairs 1 and 4 failed the rule (validate p99 0.015–0.137 s against
0.009–0.010 s); pairs 2, 3 and 5 are the result. All 10 result files are committed.

**Commits rise less than 4×.** A sink flushes only when rows are waiting, and rows
reach it in 50 ms PyFlink bundles. So the two busy sinks went from about 5 to about 10
flushes/s each, not 20.

## What it costs (REL-07-flushcost)

At `soak-200` the extra commits were too few to show in CPU. To see the cost at scale,
W writers, standing for W sink subtasks, each store `soak-200`'s rate in commits the
size each interval gives:

| writers | commits/s, 200 → 50 ms | TimescaleDB CPU, 200 → 50 ms |
|---|---|---|
| 1 | 5 → 20 | 6.0 → 9.4 % |
| 3 | 14 → 60 | 14.8 → 22.5 % |
| 12 | 60 → 236 | 36.0 → 41.8 % |
| 20 | 99 → 401 | 51.1 → 61.6 % |

- **About 0.35 ms of database CPU per extra commit**, including the WAL sync. For the
  job as it runs (+9.6 commits/s), that is about 0.3 % of a core.
- **The connection limit comes first.** The database allows 25 connections
  (`timescaledb-tune` for 512 MB and 1 CPU). The job holds 3 sink connections per
  subtask, so it runs out at about parallelism 7. There, the shorter flush would cost
  2–7 % of a database core.
- **Above about 20,000 ev/s per subtask the setting stops mattering**, because a sink
  then fills its 1,000-row batch before the timer fires. This follows from the sink's
  settings (1,000 rows per 50 ms); it was not measured.

## Limits

- **One laptop, one load.** The emulator sends `soak-200` at most, so the scale
  figures come from the database-only sweep, not from the pipeline.
- **Catch-up from a backlog was not measured at 50 ms.** Reading a backlog (after F2,
  or in the engine comparison), the job stores about 1,000–1,300 rows/s
  (PRC-06-pipe-tput, at 200 ms on another laptop). That does not fill a 1,000-row
  batch in 50 ms, so the sinks still flush on the timer, with about 4 times the
  commits of 200 ms. REL-07-flushcost suggests the database can take that; the job's
  catch-up rate at 50 ms is not known.
- **The laptop's disk is fast.** On Docker Desktop each commit's disk sync is cheap.
  On a cloud disk each sync costs more, so the cost would show at fewer subtasks.
- **What is left of the delay is the other timers:** the two PyFlink bundles and
  Flink's network buffer timeout. They were not changed, because M7 asks for one
  change.
- **M6 has to state its `FLUSH_MS`.** Both Flink jobs in the engine comparison read
  it, and the default is now 50 ms, so the M6 result says which value it ran at.

## Rows

| id | what |
|---|---|
| REL-07-base | Baseline and profile (steps 1 and 2) |
| REL-07-flush | 3 + 3 runs before and after (step 4) |
| REL-07-flushcost | The commit cost at 1 to 20 writers |
| REL-07-M1 | M1 at 50 ms |
| REL-07-F2, REL-06-F2 | F2 at 50 ms, 1 and 3 runs |
