# Contract: database

**Version:** v1.4 · 2026-11-18 (`reconciliation_final`, #98) · v1.3 · 2026-11-07 (DLQ by reason counts a replayed line once; replay sets `replayed_at` after delivery, [L-replay](../decisions/log.md)) · v1.2 · 2026-11-02 (`run_id` in the `ingest_ledger` key, [L-ledger-gaps](../decisions/log.md)) · v1.1 · 2026-11-01 (`quality_events` write rules, [L-quality-events](../decisions/log.md)) · v1 · 2026-10-21 (open questions settled, see [Decisions](#decisions-v1) and [L-db-v1](../decisions/log.md))
**Producers:** Processing (Flink: `telemetry`, `device_state`, `quality_events`; reconciliation job: `reconciliation`, `reconciliation_final`, `control_record`), Ingestion (ingest sink: `dlq_events`, `ingest_ledger`) · **Consumers:** Storage & Serving (Grafana), Processing (reconciliation)
**Decided by:** [ADR-0002](../decisions/adr/0002-correctness-model.md), [ADR-0003](../decisions/adr/0003-storage-and-freshness.md), [L-dashboard](../decisions/log.md)

There is one TimescaleDB with eight tables. Storage & Serving owns the schema and may
reshape it for a query it needs. Writers and readers build against the shapes in this
file.

## Common rules

- **Time columns are `timestamptz`.** `stored_at` and `dlq_at` default to
  `clock_timestamp()`, not `now()`. `now()` is the start of the transaction, so in a
  batched insert every row would get the time the batch started, and that would hide
  the sink's batching delay.
- **The identity is `(source_id, run_id, device_id, seq)`.** Writes on it are
  idempotent upserts (`ON CONFLICT … DO UPDATE`).
- **Retention is sized for a laptop.** Hypertables use retention policies. `dlq_events`
  is a plain table keyed by `dlq_id`, so a scheduled job (`pulse_dlq_retention`,
  hourly) deletes its old rows.
- **Schema creation:** the SQL files in `src/storage-serving/timescaledb/init/`,
  applied once in name order by `infra/timescaledb/010_pulse_schema.sh` on an empty
  volume. After a schema change, `make db-reset` applies them again.

## `telemetry`

Every valid event, one row per identity.

- **Writer:** Flink.
- **Readers:** the history aggregate, reconciliation, the comparison slice.
- **Hypertable** on `ts`, with 1-hour chunks.
- **Unique key:** `(source_id, run_id, device_id, seq, ts)`. TimescaleDB requires the
  partition column in unique keys, and `ts` is fixed per identity.
- **Retention:** 7 days.
- **Indexes:** `(device_id, ts DESC)` and `(run_id)`.

| Column | Type | Nullable | Notes |
|---|---|---|---|
| `source_id` | text | no | |
| `run_id` | text | no | |
| `device_id` | text | no | |
| `seq` | integer | no | |
| `ts` | timestamptz | no | Event time |
| `heart_rate_bpm` | double precision | no | |
| `spo2_pct` | double precision | no | |
| `steps_cumulative` | integer | no | |
| `skin_temp_c` | double precision | no | |
| `battery_pct` | double precision | no | |
| `activity` | text | no | |
| `is_late` | boolean | no | Set at first arrival. A replay does not change it. |
| `origin` | text | no | `live`, `spill` or `dlq_replay` |
| `ingested_at` | timestamptz | no | |
| `validated_at` | timestamptz | no | |
| `stored_at` | timestamptz | no | Default `clock_timestamp()` |

## `device_state`

The latest reading per device, for the live view.

- **Writer:** Flink.
- **Reader:** Grafana (the live view).
- **Primary key:** `(source_id, device_id)`.
- **Out-of-order guard:** `ON CONFLICT (source_id, device_id) DO UPDATE … WHERE EXCLUDED.ts > device_state.ts`.
  A late event never overwrites newer state.

| Column | Type | Nullable | Notes |
|---|---|---|---|
| `source_id` | text | no | |
| `device_id` | text | no | |
| `run_id` | text | no | The run of the latest event |
| `seq` | integer | no | The latest seq |
| `ts` | timestamptz | no | Event time of the latest event |
| `heart_rate_bpm` | double precision | no | |
| `spo2_pct` | double precision | no | |
| `steps_cumulative` | integer | no | |
| `skin_temp_c` | double precision | no | |
| `battery_pct` | double precision | no | |
| `activity` | text | no | |
| `last_seen_at` | timestamptz | no | `clock_timestamp()` at the last upsert |

## `quality_events`

Data-quality observations from Flink.

- **Writer:** Flink.
- **Readers:** the health view and reconciliation.
- **Hypertable** on `detected_at`, with 1-day chunks.
- **Key:** `(source_id, run_id, device_id, seq, kind, detected_at)`.
- **Writes are insert-only** (`ON CONFLICT DO NOTHING`). A row is never updated, so
  a `gap_closed` row is added next to its `gap_pending` row, not over it.
- **`detected_at` is an event time, never the wall clock.** Reprocessing after a
  restart then writes the same key, and the insert skips it.
- **Retention:** 7 days.

When Flink writes each kind, per `(source_id, run_id, device_id)` (ADR-0002, [L-quality-events](../decisions/log.md)):

| `kind` | Written when | `detected_at` |
|---|---|---|
| `late` | A stored event is below the watermark (max `ts` − 10 s). It also has `is_late` in `telemetry`. | The event's `ts` |
| `duplicate` | A seq this key has already stored arrives again. It is not stored again. One row per seq, however many copies arrive. | The event's `ts` |
| `gap_pending` | A seq is still missing once the watermark passes the event that revealed the gap (10 s). A seq that arrives within those 10 s gets no row. | The `ts` of the event that revealed the gap |
| `gap_closed` | A seq with a `gap_pending` row arrives. | The event's `ts` |

A seq with `gap_pending` and no `gap_closed` is still missing (a dropout, a corrupt
event in the DLQ, or loss). Reconciliation gives it its outcome. A device that stops
within 10 s of revealing a gap (for example at the end of a run) never moves its
watermark past it, so that gap gets no `gap_pending` row; reconciliation still
labels those seqs.

| Column | Type | Nullable | Notes |
|---|---|---|---|
| `source_id` | text | no | |
| `run_id` | text | no | |
| `device_id` | text | no | |
| `seq` | integer | no | The seq the row is about. A gap of several seqs has one row per missing seq. |
| `kind` | text | no | `late`, `duplicate`, `gap_pending` or `gap_closed` |
| `detected_at` | timestamptz | no | An event time, see the table above |

## `dlq_events`

Every rejected line, so it can be inspected in SQL.

- **Writer:** the ingest sink, with `ON CONFLICT (dlq_id) DO NOTHING`. Not an upsert:
  re-reading the topic must not clear `replayed_at`.
- **Updater:** replay sets `replayed_at`, once Kafka has acknowledged the line ([dlq-events](dlq-events.md#replay)).
- **Readers:** the health view, reconciliation and replay.
- **Primary key:** `dlq_id`.
- **Retention:** 7 days, matching the topic, by the scheduled job (see Common rules).
- **Indexes:** `(run_id, reason_code)` and `(dlq_at)`.

| Column | Type | Nullable | Notes |
|---|---|---|---|
| `dlq_id` | text | no | |
| `source_id` | text | no | |
| `run_id` | text | no | |
| `device_id` | text | yes | Null if unreadable |
| `seq` | integer | yes | Null if unreadable. Reconciliation matches it through the control record's `seq_replaced`. |
| `reason_code` | text | no | |
| `rule` | text | no | |
| `detail` | jsonb | no | |
| `raw_line` | text | no | |
| `raw_line_b64` | text | no | The exact bytes, for replay |
| `origin` | text | no | |
| `replay_of` | text | yes | The `dlq_id` of the previous attempt, for a failed replay |
| `flags` | text | yes | |
| `contract_version` | text | no | |
| `connection_id` | text | no | |
| `line_no` | integer | no | |
| `ingested_at` | timestamptz | no | |
| `validated_at` | timestamptz | no | |
| `dlq_at` | timestamptz | no | Default `clock_timestamp()` |
| `replayed_at` | timestamptz | yes | |

## `telemetry_1m`

The 1-minute history behind the one history question.

- **Writer:** a TimescaleDB continuous aggregate over `telemetry`, with real-time
  aggregation on (`materialized_only = false`), so minutes not yet refreshed are
  computed from `telemetry` and the panel never lags.
- **Refresh:** every minute, looking back 1 day, so late events and DLQ replays,
  which can come long after their minute ([ADR-0009](../decisions/adr/0009-dlq-replay-path.md)),
  land in their minute. For anything older, the run-end job can run one full
  refresh over the run's range (`CALL refresh_continuous_aggregate(...)`). The
  1-day look-back stays well below `telemetry`'s 7-day retention, so a refresh never
  wipes history. Agreed on Oct 19 (#44).
- **Reader:** Grafana (the history panel).
- **Retention:** 90 days.

| Column | Type | Nullable | Notes |
|---|---|---|---|
| `bucket` | timestamptz | no | `time_bucket('1 minute', ts)` |
| `run_id` | text | no | |
| `device_id` | text | no | |
| `activity` | text | no | |
| `avg_heart_rate_bpm` | double precision | no | |
| `min_heart_rate_bpm` | double precision | no | |
| `max_heart_rate_bpm` | double precision | no | |
| `samples` | integer | no | `count(*)::integer` |

## `reconciliation`

One outcome for every expected seq of a run ([ADR-0002](../decisions/adr/0002-correctness-model.md)).

- **Writer:** the reconciliation job: every 60 s during a run, and once more at run
  end ([L-recon-live](../decisions/log.md)). It is a long-running Compose service,
  `reconciliation` ([metrics](metrics.md#rules)). It joins `telemetry`,
  `dlq_events`, the ingest ledger and the control record.
- **Readers:** the health view and the M1 report.
- **Primary key:** `(source_id, run_id, device_id, seq)`.

| Column | Type | Nullable | Notes |
|---|---|---|---|
| `source_id` | text | no | |
| `run_id` | text | no | |
| `device_id` | text | no | |
| `seq` | integer | no | |
| `outcome` | text | no | `O1_stored` … `O8_recovered`, `pipeline_loss`, `unexplained` |
| `evidence` | text | yes | A `dlq_id`, a ledger gap, or a control-record `anomaly_id` |

## `reconciliation_final`

One row per run once its final pass has run (#98), so the health view can tell a
final count from the last live pass of a finished run.

- **Writer:** the reconciliation job, at the end of a final pass (`make recon-final`).
  It upserts the run's row, so running it again replaces `finalized_at` and the counts.
  A run that has not ended (no next `run_started`) gets no row.
- **Readers:** the health view's Unaccounted panel and the M1 report.
- **Primary key:** `(source_id, run_id)`.

| Column | Type | Nullable | Notes |
|---|---|---|---|
| `source_id` | text | no | |
| `run_id` | text | no | |
| `finalized_at` | timestamptz | no | When the final pass finished |
| `expected` | integer | no | Expected seqs the final pass counted |
| `unaccounted` | integer | no | `pipeline_loss` plus `unexplained`, the count `recon-final` prints and exits on; 0 passes M1 |

## `ingest_ledger`

A copy of the `ingest-ledger` topic, kept so the health view and reconciliation can
query it in SQL.

- **Writer:** the ingest sink, which also writes `dlq_events`, with `ON CONFLICT DO NOTHING`
  on the key.
- **Readers:** the health view and reconciliation.
- **Key:** `(source_id, run_id, logged_at, event)`. One reconnect can write a `gap`
  record for each of two runs in the same millisecond ([L-ledger-gaps](../decisions/log.md)).
- **Hypertable** on `logged_at`, with 1-day chunks, so the retention policy applies.
- **Retention:** 7 days.

| Column | Type | Nullable | Notes |
|---|---|---|---|
| `source_id` | text | no | |
| `run_id` | text | no | |
| `event` | text | no | |
| `logged_at` | timestamptz | no | |
| `connection_id` | text | yes | |
| `payload` | jsonb | no | The whole ledger event, including the event-specific fields |

## `control_record`

The emulator's ground truth for a run, captured so that reconciliation can join
against it.

- **Writer:** the reconciliation job. Each pass (every 60 s, and the one at run end)
  reads `GET /control-record` and upserts the run's entries, so a dropout is explained
  during the run, not only at its end.
- **Readers:** reconciliation and the M1/M2 reports.
- **Key:** `(source_id, run_id, recorded_at, anomaly_id)`. Two entries can share a
  millisecond, but each has its own `anomaly_id`. The emulator numbers them again from
  `a-0001` after a restart, so `recorded_at` stays in the key.

| Column | Type | Nullable | Notes |
|---|---|---|---|
| `source_id` | text | no | |
| `run_id` | text | no | The run whose time span contains the entry |
| `recorded_at` | timestamptz | no | The entry's own timestamp, set by the emulator |
| `record_kind` | text | no | `lifecycle`, `control` or `anomaly` |
| `scenario` | text | yes | For anomalies: `dropout`, `corrupt`, `late`, `schema-change`, `combined` |
| `anomaly_id` | text | no | For example `a-0007`. Every entry has one, lifecycle and control entries too |
| `details` | jsonb | no | Includes `first_missing_seq`, `last_missing_seq`, `seq_replaced` where they apply |
| `coverage` | text | yes | Set by reconciliation: `seen`, or `not_seen` when the anomaly was injected while we were not connected |

## Queries

**Live view:** the latest readings per device, and whether each device is active.

```sql
SELECT device_id, heart_rate_bpm, spo2_pct, skin_temp_c, steps_cumulative, battery_pct, activity,
       ts, now() - last_seen_at AS since_last_seen
FROM device_state
ORDER BY device_id;
```

**History question:** how heart rate trends over a run, by activity and by device.

```sql
SELECT bucket, device_id, activity, avg_heart_rate_bpm
FROM telemetry_1m
WHERE run_id = $run_id
ORDER BY bucket;
```

**Unaccounted events:** this must be 0.

```sql
SELECT count(*) FROM reconciliation
WHERE run_id = $run_id AND outcome IN ('unexplained', 'pipeline_loss');
```

**Final count of a finished run:** no row means the final pass has not run.

```sql
SELECT finalized_at, expected, unaccounted FROM reconciliation_final WHERE run_id = $run_id;
```

**DLQ by reason:** a line that fails again after a replay has a second row; it counts once.

```sql
SELECT reason_code, count(*) FROM dlq_events WHERE run_id = $run_id AND replay_of IS NULL
GROUP BY reason_code;
```

## Decisions (v1)

The four v0 open questions, settled on 2026-10-21 ([L-db-v1](../decisions/log.md)):

- **Chunk interval:** 1 hour for `telemetry` stays. At ≈143 ev/s that is about 0.5 M
  rows per chunk.
- **`quality_events`:** its own table. A gap or a duplicate has no `telemetry` row to
  flag, so it cannot be a view over `telemetry`.
- **Schema creation:** an init SQL script, as in Common rules. No migrations tool.
- **Live counts:** changed on 2026-10-29 ([L-recon-live](../decisions/log.md)).
  Reconciliation runs every 60 s during a run. Each pass re-checks the whole run, but
  only the seqs older than 30 s (the settle horizon), so events still in flight are
  not counted as missing. A pass rewrites the run's rows, so an event that arrives
  later moves from `unexplained` to its real outcome. The pass at run end checks every
  seq, and its count is the M1 result. During F2 the count rises while Flink is down
  and falls back to 0 after it recovers from its checkpoint. A failure also shows
  within 2 minutes (M4) through the live signals: DLQ by reason, and freshness.

## Changing this contract

Follow the [change process](README.md#change-process). Storage & Serving owns the
shapes. A change to a column that Flink or the ingest sink writes needs a review from
that pod.
