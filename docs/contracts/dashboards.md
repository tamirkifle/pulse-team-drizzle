# Contract: dashboards

**Version:** v1 · 2026-10-21 (open questions settled, see [Decisions](#decisions-v1))
**Producer:** Storage & Serving · **Consumers:** the operations user, the analyst, the engineer
**Decided by:** [L-dashboard](../decisions/log.md), [ADR-0003](../decisions/adr/0003-storage-and-freshness.md), [ADR-0007](../decisions/adr/0007-observability.md)

There are two Grafana views and one history panel. **This is the whole dashboard.**
The partner asked for no custom front end and nothing beyond this.

## Live view

The live view refreshes every 1 s. Its data source is TimescaleDB.

| Panel | Query / source | Shows |
|---|---|---|
| Devices now | The live-view query in [database](database.md#queries) | Latest heart rate, SpO2, temperature, steps, battery and activity per device |
| Active / silent | `device_state.last_seen_at` | A device is **silent** if `now() − last_seen_at` is above 5 s. Otherwise it is **active**. |
| Freshness | `now() − max(ts)` from `device_state` | How fresh the data is, against the 5 s budget |

## Trust and health view

This view refreshes every 5 s. Its data sources are TimescaleDB and Prometheus. A
failure must show here within 2 minutes (M4).

| Panel | Query / source | Shows |
|---|---|---|
| Events stored | `count(*)` on `telemetry` for the run | Stored count |
| DLQ by reason | The DLQ-by-reason query in [database](database.md#queries), and `pulse_validator_dlq_total` | How many landed in the DLQ, and why. **F1 turns this red.** |
| Unaccounted | The unaccounted query in [database](database.md#queries), or `pulse_reconciliation_unexplained` | Must be 0. Final after the run; during a run it shows *pending*. |
| Ingest rate | `rate(pulse_connector_lines_total[1m])` | Lines per second from the source |
| Consumer lag | The Kafka exporter (planned) | Lag per consumer group. **F2 turns this red**, together with Freshness. |
| End-to-end delay | TimescaleDB: `SELECT percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM stored_at - ts)) FROM telemetry WHERE stored_at > now() - interval '1 minute'` | p95 end-to-end delay against the 5 s target (add ≤ 1 s for the refresh) |
| Delay by stage | Prometheus: `histogram_quantile(0.95, sum by (le, stage) (rate(pulse_stage_delay_seconds_bucket[1m])))` | p95 of the ingest and validate stages |
| Source connection | `pulse_connector_connected`, `pulse_connector_reconnects_total`, and the `ingest_ledger` table | Connected, disconnects by reason, total down time, `drops_total` |
| Quality events | `quality_events` for the run, by `kind` (written by Flink, PRC-03) | Late, duplicate, gap_pending and gap_closed rows. Handled cases, not failures, so shown in one neutral colour; reconciliation gives each still-missing seq its outcome. |

## History

| Panel | Query / source | Shows |
|---|---|---|
| Heart rate over a run | The history query in [database](database.md#queries), with variables `run_id`, `device_id` and `activity` | How heart rate trends over a run, by activity and by device |

## Decisions (v1)

Settled on 2026-10-21 ([L-db-v1](../decisions/log.md)):

- **The silent threshold is 5 s.** A device reports about once per second, and an
  emulator dropout lasts 10 s or more (11–14 s observed), so a dropout shows as
  silent while a normal pause does not.
- **Unaccounted during a run:** only the final count, after the run. During a run the
  panel shows *pending*; see [database](database.md#decisions-v1).
- **Dashboards as code:** yes. They are provisioned from JSON files in the repo
  (#23), so a fresh clone (M5) gets them with no manual step.

## Changing this contract

Follow the [change process](README.md#change-process). The scope can only change
through a new decision-log row that the partner signs off.
