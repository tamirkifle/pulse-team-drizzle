# ADR-0006: Stream processing stack

## Status

Accepted · partner 2026-10-15

What the partner approved on Oct 15 is the engine choice in the deployment view:
Flink primary, Spark for the comparison only. The Plan B trigger comes from MVP §10.

Deciders: Garima Daryani, Yiting Chen · Date: 2026-10-12

## Context

Processing has to do five things:

- work in event time
- flag late events within the 10 s bound
- drop duplicates
- track every seq
- write idempotently, with recovery from a restart (F2)

The rules for all five are in [ADR-0002](0002-correctness-model.md). M6 also asks
for a narrow comparison of two engines on the same input. The team is new to Flink
(risk R1).

## Options

- **Apache Flink.** Chosen as the primary engine (MVP §3). It has event-time
  watermarks, keyed state and checkpointed recovery, and the partner names it as a
  production tool.
- **Spark Structured Streaming as the core.** Kept as Plan B. It is micro-batch, so
  latency is higher, but it is more familiar.
- **A Python stream processor** (for example quixstreams). Rejected for the core.
  It would avoid the Flink risk, but it gives no engine comparison and does not use
  the partner's named tool.

## Decision

- **Flink (JobManager plus TaskManager)** reads `valid-events`. It:
  - applies the 10 s watermark and sets `is_late`
  - drops duplicates
  - tracks seq per (source_id, run_id, device_id)
  - upserts into TimescaleDB

  It checkpoints, so a killed TaskManager restarts from the last checkpoint (F2).
- **Spark runs only the comparison slice** (1-minute average heart rate per device).
  It reads the same `valid-events` topic from Kafka, never the emulator. It is not a
  second pipeline.
- **Plan B trigger:** if no event has gone from the emulator through Flink to the live
  view by **Fri Oct 23**, the core moves to Spark, and Flink keeps only the
  comparison slice.

## Consequences

- **Spark is off by default.** It sits behind a Compose profile
  ([ADR-0008](0008-deployment.md)), so the demo stack stays small.
- **The comparison uses identical input.** Both engines replay the same Kafka
  offsets.
- **Plan B is cheap**, because validation is outside Flink
  ([ADR-0004](0004-ingestion-stack.md)).

## Evidence

- **Extra direct readers lower the emulator's ceiling** (−3 % on Linux, much more on
  macOS at high rates). That is why Spark reads from Kafka
  ([T28](../../benchmarks.md#tests), [T29](../../benchmarks.md#tests)).
- **Every direct reader gets the full stream**, so the stream cannot be shared out
  at the source ([T06](../../benchmarks.md#tests)).
- **The comparison slice was approved on Oct 15** ([L-comparison](../log.md)).
- **Spike on the slice, before the pipeline exists** ([PRC-06-lat, PRC-06-tput](../../benchmarks.md#tests); [harness](../../../src/processing/engine-comparison/README.md)). Flink 1.20 with 10 s checkpoints (default exactly-once alignment, as in the pipeline) and an at-least-once sink; Spark checkpointing every micro-batch; both jobs JVM-only (Flink SQL, Spark built-in functions, no Python per event). On identical input both engines gave identical per-minute rows. Engine cost above the 10 s bound, median p95 of 3 runs: Flink 0.95 s, Spark 2.8 s. Throughput 146k vs 83k ev/s. Worker CPU at `soak-200`: 17 % vs 99 % of a core. This supports Flink as primary for the slice as measured; PRC-06 repeats it on `valid-events` with Flink run as the pipeline runs it (PyFlink, Python per event) and Spark matched.

## Revisit when

The Oct 23 trigger fires. Nothing has gone from the emulator through Flink to the
live view.
