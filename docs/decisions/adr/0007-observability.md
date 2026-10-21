# ADR-0007: Observability

## Status

Accepted · partner 2026-10-15

What the partner approved on Oct 15 is Prometheus, in the deployment view. The rules
below (every service exposes `/metrics`, no `device_id` label) are team Draft, and they go to the
architecture review.

Deciders: Aryan Singh, Richa Sundarbhai Padhariya · Date: 2026-10-12

## Context

Two requirements depend on the trust-and-health view ([L-dashboard](../log.md)):

- **M3:** delay is shown on the health view.
- **M4:** a failure is detected there within 2 minutes.

That view needs numbers from every service: ingest rate, consumer lag, delay per
stage, DLQ counts, reconnects and unaccounted events. The business data lives in
TimescaleDB ([ADR-0003](0003-storage-and-freshness.md)).

## Options

- **Write the health metrics into TimescaleDB as well.** Rejected. Pipeline health
  would depend on the store whose health it is meant to watch.
- **Prometheus.** Chosen (MVP §3). It scrapes the services, keeps health apart from
  business data, and Grafana reads it natively.

## Decision

- **Every service exposes `/metrics`** in Prometheus format, and Prometheus scrapes
  them all.
- **Grafana reads both sources:** Prometheus for health panels, TimescaleDB for
  readings and the DLQ.
- **No `device_id` label in Prometheus.** Per-device data lives in TimescaleDB, and
  labels stay low-cardinality.
- **Names are fixed in a contract.** Metric names, types and labels are in the
  [metrics contract](../../contracts/metrics.md).

## Consequences

- **The health view keeps working when the database is slow or down**, and it can
  show that the database is slow or down.
- **Each pod adds a metrics endpoint to its service.** That is a small, shared cost.
- **End-to-end delay comes from timestamps carried with each event** (`ingested_at`,
  `validated_at`, `stored_at`). Its definition is in the metrics contract.

## Evidence

- Per-device labels are fine at 200 devices, but they break Prometheus at 100k+
  ([design insights](../../emulator-behaviour.md#design-insights)).
- Prometheus was part of the deployment view approved on Oct 15
  ([meeting note](../../meetings/2026-10-15-partner-reply.md)).

## Revisit when

A health panel needs per-device detail that SQL against TimescaleDB cannot serve fast
enough.
