# Contract: dashboards

**Version:** v0 · Proposed starting point (2026-10-15)
**Producer:** Storage & Serving · **Consumers:** the operations user, the analyst, the engineer
**Decided by:** [L-dashboard](../decisions/log.md), [ADR-0003](../decisions/adr/0003-storage-and-freshness.md), [ADR-0007](../decisions/adr/0007-observability.md)

There are two Grafana views and one history panel. **This is the whole dashboard.**
The partner asked for no custom front end and nothing beyond this.

## Live view

The live view refreshes every 1 s. Its data source is TimescaleDB.

| Panel | Query / source | Shows |
|---|---|---|
| Devices now | The live-view query in [database](database.md#queries) | Latest heart rate, SpO2, temperature, steps, battery and activity per device |
| Active / silent | `device_state.last_seen_at` | A device is **silent** if `now() − last_seen_at` is above the threshold (Draft: 5 s, see open questions). Otherwise it is **active**. |
| Freshness | `now() − max(ts)` from `device_state` | How fresh the data is, against the 5 s budget |

## Trust and health view

This view refreshes every 5 s. Its data sources are TimescaleDB and Prometheus. A
failure must show here within 2 minutes (M4).

| Panel | Query / source | Shows |
|---|---|---|
| Events stored | `count(*)` on `telemetry` for the run | Stored count |
| DLQ by reason | The DLQ-by-reason query in [database](database.md#queries), and `pulse_validator_dlq_total` | How many landed in the DLQ, and why. **F1 turns this red.** |
| Unaccounted | The unaccounted query in [database](database.md#queries), or `pulse_reconciliation_unexplained` | Must be 0 |
| Ingest rate | `rate(pulse_connector_lines_total[1m])` | Lines per second from the source |
| Consumer lag | The Kafka exporter (planned) | Lag per consumer group. **F2 turns this red**, together with Freshness. |
| End-to-end delay | TimescaleDB: `SELECT percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM stored_at - ts)) FROM telemetry WHERE stored_at > now() - interval '1 minute'` | p95 end-to-end delay against the 5 s target (add ≤ 1 s for the refresh) |
| Delay by stage | Prometheus: `histogram_quantile(0.95, sum by (le, stage) (rate(pulse_stage_delay_seconds_bucket[1m])))` | p95 of the ingest and validate stages |
| Source connection | `pulse_connector_connected`, `pulse_connector_reconnects_total`, and the `ingest_ledger` table | Connected, disconnects by reason, total down time, `drops_total` |

## History

| Panel | Query / source | Shows |
|---|---|---|
| Heart rate over a run | The history query in [database](database.md#queries), with variables `run_id`, `device_id` and `activity` | How heart rate trends over a run, by activity and by device |

## Open questions

- **The silent threshold.** The proposal is 5 s. A device reports about once per
  second at `soak-200`. A dropout must show as silent, but a normal pause must not.
- **Unaccounted during a run.** Should the panel show a live pending count, or only
  the final count after the run? See [database](database.md#open-questions).
- **Dashboards as code.** Should the dashboards be provisioned from JSON files in
  the repo, so a fresh clone (M5) gets them with no manual step? The proposal is yes.

## Changing this contract

Follow the [change process](README.md#change-process). The scope can only change
through a new decision-log row that the partner signs off.
