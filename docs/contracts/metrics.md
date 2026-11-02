# Contract: metrics

**Version:** v1 · 2026-10-29 (open questions settled, see [Decisions](#decisions-v1) and [L-contracts-v1](../decisions/log.md))
**Producers:** every pod's services · **Consumer:** Reliability/DevOps (Prometheus), Storage & Serving (health panels)
**Decided by:** [ADR-0007](../decisions/adr/0007-observability.md), [L-dashboard](../decisions/log.md)

These are the Prometheus metrics behind the trust-and-health view. Every service
serves them at `GET /metrics` on port 8000 inside its container, in Prometheus
text format. Business data such as readings and DLQ rows lives in TimescaleDB, not
here.

## Rules

- **Prefix:** every metric name starts with `pulse_`.
- **Counters** end in `_total`. Durations are in seconds and end in `_seconds`.
- **Low cardinality:** no `device_id`, `seq` or `run_id` labels. Per-device questions
  are SQL against TimescaleDB.
- **Scraping:** Prometheus scrapes every 5 s.
- **Reconciliation is a long-running service.** It runs every 60 s during a run
  ([L-recon-live](../decisions/log.md)), so it is a Compose service named
  `reconciliation` that serves `/metrics` on port 8000, not a one-shot job.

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
| `pulse_reconciliation_unexplained` | gauge | — | reconciliation job, after every pass ([database](database.md#reconciliation)) | Unaccounted (must be 0) |
| `pulse_reconciliation_last_pass_timestamp_seconds` | gauge (Unix time) | — | reconciliation job, after every pass | Unaccounted (stale check) |

**From other sources:**

- **Kafka consumer lag** per consumer group, topic and partition, from
  [`kafka-exporter`](https://github.com/danielqsj/kafka_exporter)
  (`kafka_consumergroup_lag`). It reads each group's committed offsets. Flink commits
  its offsets only on a checkpoint (every 10 s), so Flink's lag rises and falls in
  steps of up to one checkpoint. Lag that keeps growing is the F2 signal. A partition
  with no committed offset yet reports `-1`, so panels sum only values `>= 0`.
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

## Histogram buckets

`pulse_stage_delay_seconds` uses these buckets, in seconds: 0.005, 0.01, 0.05, 0.1,
0.25, 0.5, 1, 2, 5, 10, 30 and 60. The 30 s and 60 s buckets keep a backlog readable:
a quantile cannot be higher than the highest finite bucket, so with 10 s at the top,
M3's "31 s behind" would read as 10 s.

## Decisions (v1)

The three v0 open questions, settled on 2026-10-29 ([L-contracts-v1](../decisions/log.md)):

- **Consumer lag comes from `kafka-exporter`.** The broker's JMX metrics do not include
  the lag of each consumer group, so the JMX exporter cannot give it.
- **Reconciliation publishes `pulse_reconciliation_unexplained` as a gauge.** It runs
  during the run, every 60 s, so Prometheus can scrape it, and the gauge keeps the
  count's history: during F2 the Unaccounted panel shows it rise and fall back to 0
  ([L-recon-live](../decisions/log.md)). Each pass writes the `reconciliation` table and
  sets the gauge, so the two agree.
- **The histogram buckets** are the ones [above](#histogram-buckets).

## Changing this contract

Follow the [change process](README.md#change-process). Reliability/DevOps reviews
every change.
