# Contract: database

**Version:** v0 · Proposed starting point (2026-10-15)
**Producers:** Processing (Flink: `telemetry`, `device_state`, `quality_events`; reconciliation job: `reconciliation`, `control_record`), Ingestion (DLQ sink: `dlq_events`, `ingest_ledger`) · **Consumers:** Storage & Serving (Grafana), Processing (reconciliation)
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
- **Retention values are proposals.** They are sized for a laptop.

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
- **Hypertable** on `detected_at`.
- **Key:** `(source_id, run_id, device_id, seq, kind, detected_at)`.
- **Retention:** 7 days.

| Column | Type | Nullable | Notes |
|---|---|---|---|
| `source_id` | text | no | |
| `run_id` | text | no | |
| `device_id` | text | no | |
| `seq` | integer | no | For a gap, the first missing seq |
| `kind` | text | no | `late`, `duplicate`, `gap_pending` or `gap_closed` |
| `detected_at` | timestamptz | no | |

## `dlq_events`

Every rejected line, so it can be inspected in SQL.

- **Writer:** the DLQ sink.
- **Updater:** replay sets `replayed_at`.
- **Readers:** the health view, reconciliation and replay.
- **Primary key:** `dlq_id`.
- **Retention:** 7 days, matching the topic.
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

- **Writer:** a TimescaleDB continuous aggregate over `telemetry`, refreshed every
  minute.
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
| `samples` | integer | no | |

## `reconciliation`

One outcome for every expected seq of a run ([ADR-0002](../decisions/adr/0002-correctness-model.md)).

- **Writer:** the reconciliation job, after each run. It joins `telemetry`,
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

## `ingest_ledger`

A copy of the `ingest-ledger` topic, kept so the health view and reconciliation can
query it in SQL.

- **Writer:** the DLQ sink service, which also consumes `ingest-ledger`.
- **Readers:** the health view and reconciliation.
- **Key:** `(source_id, logged_at, event)`.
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

- **Writer:** the reconciliation job. At run end it reads `GET /control-record`.
- **Readers:** reconciliation and the M1/M2 reports.
- **Key:** `(source_id, run_id, recorded_at, record_kind)`.

| Column | Type | Nullable | Notes |
|---|---|---|---|
| `source_id` | text | no | |
| `run_id` | text | no | The run whose time span contains the entry |
| `recorded_at` | timestamptz | no | The entry's own timestamp, set by the emulator |
| `record_kind` | text | no | `lifecycle`, `control` or `anomaly` |
| `scenario` | text | yes | For anomalies: `dropout`, `corrupt`, `late`, `schema-change`, `combined` |
| `anomaly_id` | text | yes | For example `a-0007` |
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

**DLQ by reason:**

```sql
SELECT reason_code, count(*) FROM dlq_events WHERE run_id = $run_id GROUP BY reason_code;
```

## Open questions

- **Chunk interval:** is 1 hour right for `telemetry`? At ≈143 ev/s that is about
  0.5 M rows per chunk.
- **`quality_events`:** does it need its own table, or can it be a view over Flink's
  output in `telemetry`?
- **Schema creation:** an init SQL script mounted into the TimescaleDB container, or
  a migrations tool? v0 proposes an init script, for the fewest moving parts.
- **Live counts:** should reconciliation also run live during a run, so the health
  view's "unaccounted" panel updates? Or only after the run, with a pending count
  shown meanwhile?

## Changing this contract

Follow the [change process](README.md#change-process). Storage & Serving owns the
shapes. A change to a column that Flink or the DLQ sink writes needs a review from
that pod.
