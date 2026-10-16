# Contract: metrics

**Version:** v0 · Proposed starting point (2026-10-15)
**Producers:** every pod's services · **Consumer:** Reliability/DevOps (Prometheus), Storage & Serving (health panels)
**Decided by:** [ADR-0007](../decisions/adr/0007-observability.md), [L-dashboard](../decisions/log.md)

These are the Prometheus metrics behind the trust-and-health view. Every service
serves them at `GET /metrics`, in Prometheus text format. Business data such as
readings and DLQ rows lives in TimescaleDB, not here.

## Rules

- **Prefix:** every metric name starts with `pulse_`.
- **Counters** end in `_total`. Durations are in seconds and end in `_seconds`.
- **Low cardinality:** no `device_id`, `seq` or `run_id` labels. Per-device questions
  are SQL against TimescaleDB.
- **Scraping:** Prometheus scrapes every 5 s.

## Metrics

| Metric | Type | Labels | Emitted by | Feeds panel |
|---|---|---|---|---|
| `pulse_connector_lines_total` | counter | — | connector | Ingest rate |
| `pulse_connector_connected` | gauge (0/1) | — | connector | Source connection |
| `pulse_connector_reconnects_total` | counter | `reason` | connector | Disconnects |
| `pulse_connector_producer_drops_total` | counter | — | connector | Dropped by us (must stay 0) |
| `pulse_validator_events_total` | counter | `result` | validator | Valid vs DLQ rate |
| `pulse_validator_dlq_total` | counter | `reason_code` | validator | DLQ by reason |
| `pulse_stage_delay_seconds` | histogram | `stage` | connector, validator | Per-stage delay before storage |
| `pulse_reconciliation_unexplained` | gauge | — | reconciliation job | Unaccounted (must be 0) |

**From other sources:**

- **Kafka consumer lag** per consumer group, from a Kafka exporter. This is
  planned, and the exporter is an open question below.
- **Flink metrics** from the Flink Prometheus reporter: busy time, backpressure,
  checkpoint duration, and restarts.

## Labels

| Field | Type | Unit | Nullable | Notes |
|---|---|---|---|---|
| `reason` | string | — | no | `evicted`, `silent`, `source_closed`, `source_stopped`, `error` |
| `result` | string | — | no | `valid` or `dlq` |
| `reason_code` | string | — | no | The validator's reason codes ([values](data-dictionary.md#values)) |
| `stage` | string | — | no | `ingest` or `validate` |

## Delay by stage

Each event carries a timestamp from every hop. Everything runs on one host, so one
clock covers them all.

| Stage | Formula | Measured at |
|---|---|---|
| `ingest` | `ingested_at − ts` | connector |
| `validate` | `validated_at − ingested_at` | validator |
| store | `stored_at − validated_at` | SQL over `telemetry` |
| end to end | `stored_at − ts`, plus the live-view refresh (≤ 1 s) | SQL over `telemetry`; this is M3 ([test plan](../test-plan.md#m3-p95-end-to-end-delay--5-s)) |

`stored_at` is set by the database (`clock_timestamp()`), and no service reads it
back. So the store stage and the end-to-end delay are computed in SQL, not as
Prometheus metrics. Flink's own time inside the job comes from the Flink reporter.

## Open questions

- **Which Kafka exporter for consumer lag?** For example `kafka-exporter` or the JMX
  exporter.
- **How does reconciliation publish `pulse_reconciliation_unexplained`?** As a
  metric from a small service, or does Grafana read the SQL count directly?
- **The histogram buckets for `pulse_stage_delay_seconds`.** The proposal is 0.005,
  0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5 and 10 s.

## Changing this contract

Follow the [change process](README.md#change-process). Reliability/DevOps reviews
every change.
