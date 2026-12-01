# Contract: dashboards

**Version:** v1.4 · 2026-11-20: Unaccounted shows not final for a finished run without a final pass. v1.3 · 2026-11-18: Unaccounted follows the Run filter. v1.2 · 2026-11-09: Delay by stage adds the store stage from telemetry. v1.1 · 2026-11-07: the end-to-end delay leaves out DLQ replays ([L-replay](../decisions/log.md)). v1 · 2026-10-21 (open questions settled, see [Decisions](#decisions-v1))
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
| DLQ by reason | The DLQ-by-reason query in [database](database.md#queries), and `pulse_validator_dlq_total` | How many landed in the DLQ, and why. **F1 turns this red.** The query counts each line once; the counter is a send rate, so a replay that fails again shows in it a second time. |
| Unaccounted | `pipeline_loss` plus `unexplained` rows in `reconciliation` for the selected run (the unaccounted query in [database](database.md#queries)), and `pulse_reconciliation_last_pass_timestamp_seconds` for the stale check | Must be 0. Follows the Run filter. For the current run (the newest `run_started`) it is updated every 60 s, rises during F2 and falls back to 0 after recovery, and shows **stale**, not the last count, when `time() - pulse_reconciliation_last_pass_timestamp_seconds > 120` or the series is missing, so a stopped job cannot show a false 0. A finished run shows its final count from `reconciliation_final` once `make recon-final` has run, and **not final** until then (#98). A run with no reconciliation rows shows **not reconciled**. |
| Ingest rate | `rate(pulse_connector_lines_total[1m])` | Lines per second from the source |
| Consumer lag | `sum by (consumergroup) (min_over_time((kafka_consumergroup_lag >= 0)[30s:5s]))` (the 30 s floor: Flink commits offsets only at a 10 s checkpoint, so raw lag is a sawtooth even when healthy) from `kafka-exporter` ([metrics](metrics.md)) | Lag per consumer group. **F2 turns this red**, together with Freshness. |
| End-to-end delay | TimescaleDB: `SELECT percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM stored_at - ts)) FROM telemetry WHERE stored_at > now() - interval '1 minute' AND origin <> 'dlq_replay'` | p95 end-to-end delay against the 5 s target (add ≤ 1 s for the refresh). A replay's delay is the time it sat in the DLQ, so it is left out. |
| Delay by stage | Prometheus: `histogram_quantile(0.95, sum by (le, stage) (rate(pulse_stage_delay_seconds_bucket[1m])))` | p95 of the ingest and validate stages, and the store stage (`stored_at - validated_at` from `telemetry` in SQL, leaving out DLQ replays, as in [metrics](metrics.md#delay-by-stage)). Store covers several phases: the wait in `valid-events`, the Flink job's steps and the database write. |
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
- **Unaccounted during a run:** changed on 2026-10-29. The panel shows the count from
  the last reconciliation pass (every 60 s), and the final count after the run; see
  [database](database.md#decisions-v1) and [L-recon-live](../decisions/log.md).
- **Dashboards as code:** yes. They are provisioned from JSON files in the repo
  (#23), so a fresh clone (M5) gets them with no manual step.

## Changing this contract

Follow the [change process](README.md#change-process). The scope can only change
through a new decision-log row that the partner signs off.
