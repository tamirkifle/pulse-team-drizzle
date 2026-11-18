# ADR-0003: Storage and freshness

## Status

Accepted · partner 2026-10-15

Deciders: Richa Sundarbhai Padhariya, Aryan Singh · Date: 2026-10-12

## Context

M3 asks for a p95 end-to-end delay of 5 s or less, from event `ts` to visible in the
live view ([requirements](../../requirements.md#metrics)). Three facts bear on it:

- The live view cannot wait for watermarks or windows.
- Grafana's default 5 s minimum refresh would use the whole budget on its own
  ([design insights](../../emulator-behaviour.md#design-insights)).
- Readings, latest state, DLQ rows, quality events and 1-minute history all need a
  home, and the team prefers one system to run over two.

## Options

- **TimescaleDB** (PostgreSQL with time-series extensions). Chosen. One SQL store
  for time-series and relational data, with hypertables and continuous aggregates.
- **ClickHouse.** Rejected. Fast scans, but it is a second query dialect, and
  latest-state upserts and the DLQ fit Postgres better.
- **Plain PostgreSQL.** Rejected. No hypertables or continuous aggregates for the
  history question.
- **Live view from the raw `telemetry` table.** Rejected. Asking "latest per device"
  over a growing table gets slower as the table grows.
- **A latest-state table `device_state`.** Chosen. One row per device, with the
  latest values in it.

## Decision

- **One TimescaleDB holds everything:** readings (`telemetry`), the latest state per
  device (`device_state`), quality events, DLQ rows, 1-minute history
  (`telemetry_1m`), reconciliation results, and copies of the ingest ledger and the
  control record. The tables are defined in the
  [database contract](../../contracts/database.md).
- **The live view reads `device_state`.** It never scans `telemetry`.
- **Grafana refreshes the live view every 1 s.**
- **The Flink JDBC sink flushes on time, not only on batch size.** With the defaults
  it waits for 5,000 rows or a checkpoint. At 186 ev/s a 5,000-row batch takes
  ≈27 s to fill.
- **Target delay budget, once tuned: ≈1.3–1.5 s end to end.** This is an estimate,
  not a measurement. With default settings the same path sums to ≈10–16 s and
  fails M3.

## Consequences

- The idempotent upsert ([ADR-0002](0002-correctness-model.md)) absorbs duplicates
  and replays in the same database that serves the views.
- `device_state` must ignore out-of-order events. Its upsert only applies when the
  new `ts` is later than the stored one.
- The latest-state choice is measured: with 4.7 M `telemetry` rows, the live view's
  query on `device_state` takes 0.38 ms at p95, against 101 ms for a naive scan of
  `telemetry`, about 300 times slower ([STO-06-scan](../../benchmarks.md#tests)).
- History is kept as a 1-minute rollup, so the history question never scans raw
  rows.

## Evidence

- **Source to connector delay:** the first stage takes milliseconds (p95 1.4 ms on
  Linux, 2 ms on macOS), so almost the whole budget belongs to our pipeline
  ([T10](../../benchmarks.md#tests), [T23](../../benchmarks.md#tests)).
- **Stage budget estimate:** from the design notes, combining general knowledge of
  Kafka, Flink and Grafana defaults with estimates. It is to be replaced by the
  profiling run ([test plan](../../test-plan.md#profiling-method)).
- **Partner approval:** this was one of the three Gate 1 decision records approved on
  Oct 15 ([meeting note](../../meetings/2026-10-15-partner-reply.md)).

## Revisit when

- The measured p95 end-to-end delay exceeds 3 s on the demo laptop, or
- a live-view query p95 exceeds 200 ms.
