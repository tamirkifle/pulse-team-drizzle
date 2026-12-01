# Data dictionary

**Version:** v1.1 · 2026-11-07: replay `connection_id`, `line_no` and `ingested_at` (ING-06, [L-replay](../decisions/log.md)). v1 · 2026-10-29 ([L-contracts-v1](../decisions/log.md))

This is every field name used at every layer of Pulse: Kafka headers, message
values, ledger events, database columns and metric labels. The other contracts use
only names from this file. To add a name, add it here first, in the same PR, with a
reason.

The nine source fields come from the emulator. For those, the vendored
[emulator/DATA_DICTIONARY.md](../../emulator/DATA_DICTIONARY.md) and
[emulator/schema.json](../../emulator/schema.json) are authoritative, and this file
only adds lineage.

## Conventions

- **Case:** names are `snake_case`.
- **Unit suffixes:** a numeric name carries its unit: `_bpm`, `_pct`, `_c`, `_s`.
- **Event time vs our time:** `ts` is the event time, set by the device. Every
  `*_at` name is our own wall-clock time. Both are UTC, ISO-8601 with millisecond
  precision and a `Z` suffix, for example `2026-10-15T12:00:01.123Z`.
- **Ids:** every id is a string.
- **Identity:** an event's identity is `(source_id, run_id, device_id, seq)`
  ([ADR-0002](../decisions/adr/0002-correctness-model.md)).

## Fields

| Field | Type | Unit | Nullable | Set by | First appears in | Lineage |
|---|---|---|---|---|---|---|
| `device_id` | string | — | no (yes in a DLQ row when unreadable) | emulator | TCP line | Pattern `^pulse-dev-[0-9]{3,}$` ([L-ids](../decisions/log.md)). Also the Kafka key ([L-keys](../decisions/log.md)). |
| `ts` | string (ISO-8601) | UTC | no | emulator | TCP line | Event generation time. Late events keep their original `ts`. |
| `seq` | integer | — | no (yes in a DLQ row when unreadable) | emulator | TCP line | Per device, ≥ 1, +1 per event. Keeps counting during a dropout. Resets to 1 at `POST /profile`. |
| `heart_rate_bpm` | number | beats/min | no | emulator | TCP line | Range 45–175 in `schema.json`. Renamed to `hr_bpm` during a schema change. |
| `spo2_pct` | number | % | no | emulator | TCP line | Range 94–100 in `schema.json`. Renamed to `spo2` during a schema change. |
| `steps_cumulative` | integer | steps | no | emulator | TCP line | ≥ 0, never decreases |
| `skin_temp_c` | number | °C | no | emulator | TCP line | Range 33.0–37.5 |
| `battery_pct` | number | % | no | emulator | TCP line | Range 5–100 |
| `activity` | string | — | no | emulator | TCP line | `rest`, `walk` or `run` |
| `source_id` | string | — | no | connector | `raw-events` header | The emulator instance. `emu-1` for our single emulator. |
| `run_id` | string | — | no | connector | `raw-events` header | Identifies one run, which starts with `POST /profile` or an emulator restart. Minted by the connector when it finds the run (`r-YYYYMMDD-HHMM-<6 hex>`); `warmup` before the first run ([raw-events](raw-events.md#runs)). |
| `previous_run_id` | string | — | yes | connector | `ingest-ledger` | The run that a `run_started` event ends |
| `first_ts` | string (timestamp) | UTC | yes | connector | `ingest-ledger` | On `run_started`: the emulator `ts` of the line that started the run, or of the control-record `profile` entry when `cause` is `restart_check` |
| `first_device` | string | — | yes | connector | `ingest-ledger` | On `run_started`: the device whose reset started the run. `null` for `restart_check`. |
| `cause` | string | — | yes | connector | `ingest-ledger` | On `run_started`: `seq_reset` (found in the stream) or `restart_check` (a profile change while the connector was down) |
| `connection_id` | string | — | no | connector, replay | `raw-events` header | One TCP connection to the emulator, for example `c-0007`; on a replayed line, one replay run, for example `replay-20261107-1922-a7f3c2` ([raw-events](raw-events.md#replays)) |
| `line_no` | integer | — | no | connector, replay | `raw-events` header | Position of the line within its connection (or replay run), from 1. Gives arrival order. |
| `ingested_at` | string (ISO-8601) | UTC | no | connector | `raw-events` header | When the connector framed the complete line. A replay keeps the original's. |
| `origin` | string | — | no | connector, replay | `raw-events` header | `live`, `spill` or `dlq_replay` (see [Values](#values)) |
| `replay_of` | string | — | yes | replay | `raw-events` header | The `dlq_id` being replayed. Set only when `origin` is `dlq_replay`. |
| `flags` | string (comma-separated) | — | yes | connector | `raw-events` header | Zero or more of `key_fallback`, `oversize`, `cut_at_disconnect` |
| `validated_at` | string (ISO-8601) | UTC | no | validator | `valid-events`, `dlq-events` | When the validator accepted or rejected the line |
| `contract_version` | string | — | no | validator | `valid-events`, `dlq-events` | The first 12 hex characters of the sha256 of the `schema.json` used, plus `+a<n>` when alias map version n was applied |
| `aliases_applied` | array of strings | — | yes | validator | `valid-events` | Schema field names filled in from the alias map on a replayed line ([valid-events](valid-events.md#rules)) |
| `dlq_id` | string | — | no | validator | `dlq-events` | A unique id for one rejected line: `<source_id>:<connection_id>:<line_no>`. A replay run uses its own `connection_id` (`replay-YYYYMMDD-HHMM-<6 hex>`), so every attempt is unique. |
| `raw_line` | string | — | no | validator | `dlq-events` | The raw line as text (UTF-8; invalid bytes replaced) |
| `raw_line_b64` | string | — | no | validator | `dlq-events` | The exact original bytes, base64-encoded; replay uses these |
| `reason_code` | string | — | no | validator | `dlq-events` | The first failure (see [Values](#values)). Also a metric label. |
| `rule` | string | — | no | validator | `dlq-events` | The schema rule that failed, as a JSON pointer into `schema.json`, for example `/properties/spo2_pct/maximum` |
| `detail` | array of objects | — | no | validator | `dlq-events` | Every failure found, each with `reason_code`, `rule` and `message` |
| `dlq_at` | string (timestamp) | UTC | no | database | `dlq_events` table | Insert time of the DLQ row, from `clock_timestamp()` |
| `replayed_at` | string (timestamp) | UTC | yes | replay | `dlq_events` table | When this row's bytes were re-sent, set once Kafka acknowledged it. A failed replay (the new row written when a replayed line fails again) starts empty. Replay only picks rows where it is empty ([dlq-events](dlq-events.md#replay)). |
| `is_late` | boolean | — | no | Flink | `telemetry` table | True when `ts` was below the watermark (max `ts` seen − 10 s) on arrival |
| `stored_at` | string (timestamp) | UTC | no | database | `telemetry` table | Insert or update time, from `clock_timestamp()` (not `now()`, which is the transaction start) |
| `last_seen_at` | string (timestamp) | UTC | no | database | `device_state` table | When the latest event for this device was stored. Used for the active/silent status. |
| `kind` | string | — | no | Flink | `quality_events` table | `late`, `duplicate`, `gap_pending` or `gap_closed` |
| `detected_at` | string (timestamp) | UTC | no | Flink | `quality_events` table | An event time, never the wall clock: the `ts` of the event the row is about, or for `gap_pending` the `ts` of the event that revealed the gap ([database](database.md#quality_events)) |
| `outcome` | string | — | no | reconciliation | `reconciliation` table | One of the outcomes in [Values](#values) |
| `evidence` | string | — | yes | reconciliation | `reconciliation` table | What proved the outcome, for example a `dlq_id`, a ledger `gap`, or a control-record entry |
| `finalized_at` | timestamp | — | no | reconciliation | `reconciliation_final` table | When a run's final pass finished |
| `expected` | integer | seqs | no | reconciliation | `reconciliation_final` table | Expected seqs the final pass counted |
| `unaccounted` | integer | seqs | no | reconciliation | `reconciliation_final` table | `pipeline_loss` plus `unexplained`; 0 passes M1 |
| `bucket` | string (timestamp) | UTC | no | database | `telemetry_1m` | Start of the 1-minute bucket, by `ts` |
| `avg_heart_rate_bpm` | number | beats/min | no | database | `telemetry_1m` | Mean `heart_rate_bpm` in the bucket |
| `min_heart_rate_bpm` | number | beats/min | no | database | `telemetry_1m` | Minimum in the bucket |
| `max_heart_rate_bpm` | number | beats/min | no | database | `telemetry_1m` | Maximum in the bucket |
| `samples` | integer | — | no | database | `telemetry_1m` | Number of events in the bucket |
| `event` | string | — | no | connector | `ingest-ledger` | The ledger event type (see [Values](#values)) |
| `logged_at` | string (ISO-8601) | UTC | no | connector | `ingest-ledger` | When the connector wrote the ledger event |
| `reason` | string | — | yes | connector | `ingest-ledger` | Why a stream disconnected: `evicted`, `silent`, `source_closed`, `source_stopped`, `error`. Also a metric label. |
| `down_s` | number | s | yes | connector | `ingest-ledger` | Time from the disconnect to the reconnect |
| `disconnected_at` | string (ISO-8601) | UTC | yes | connector | `ingest-ledger` | When the connector saw the disconnect |
| `evicted_at` | string (ISO-8601) | UTC | yes | connector | `ingest-ledger` | When the watchdog detected the eviction, which is when data actually stopped |
| `reconnected_at` | string (ISO-8601) | UTC | yes | connector | `ingest-ledger` | When the new connection delivered its first line |
| `outage_s` | number | s | yes | connector | `ingest-ledger` | Time from when data stopped (`evicted_at` if known, else `disconnected_at`) to `reconnected_at` |
| `devices_with_gap` | integer | — | yes | connector | `ingest-ledger` | Devices with at least one missing seq across the outage |
| `missing_events` | integer | — | yes | connector | `ingest-ledger` | Total missing seqs across those devices |
| `devices_seq_restarted` | integer | — | yes | connector | `ingest-ledger` | Devices whose seq went backwards: a new run, not a gap |
| `devices_not_seen_again` | integer | — | yes | connector | `ingest-ledger` | Devices seen before the outage but not after it, at the time of the report |
| `missing` | object | — | yes | connector | `ingest-ledger` | Missing seq range per device: `{"pulse-dev-007": [412, 418]}` (inclusive) |
| `connected_clients` | integer | — | yes | connector | `ingest-ledger` | `/status` `connected_clients` at the moment of the ledger event |
| `clients_when_connected` | integer | — | yes | connector | `ingest-ledger` | `connected_clients` right after we connected; the baseline for eviction detection |
| `events_emitted` | integer | — | yes | connector | `ingest-ledger` | `/status` `events_emitted` at the moment of the ledger event |
| `drops_total` | integer | — | yes | connector | `ingest-ledger` | Lines dropped because the producer's local queue was full, since the connector started |
| `seconds` | number | s | yes | connector | `ingest-ledger` | Length of an injected test stall |
| `payload` | object | — | no | ingest sink | `ingest_ledger` table | The whole ledger event as JSON |
| `recorded_at` | string (timestamp) | UTC | no | emulator | `control_record` table | The control-record entry's own timestamp (the emulator's clock) |
| `record_kind` | string | — | no | emulator | `control_record` table | `lifecycle`, `control` or `anomaly` |
| `scenario` | string | — | yes | emulator | `control_record` table | The injected scenario |
| `anomaly_id` | string | — | no | emulator | `control_record` table | The entry's id, for example `a-0007`. Every entry has one, lifecycle and control entries too |
| `details` | object | — | no | emulator | `control_record` table | The entry's details, including `first_missing_seq`, `last_missing_seq` and `seq_replaced` |
| `coverage` | string | — | yes | reconciliation | `control_record` table | `seen`, or `not_seen` when an anomaly was injected while we were not connected |
| `result` | string | — | no | validator | metric label | `valid` or `dlq` |
| `stage` | string | — | no | each service | metric label | `ingest`, `validate`, `process` or `store` |

## Values

**`origin`**

- `live`: read from the emulator just now.
- `spill`: was written to local disk while Kafka was unavailable, then sent.
- `dlq_replay`: re-published from the DLQ by an operator ([ADR-0009](../decisions/adr/0009-dlq-replay-path.md)).

**`flags`**

- `key_fallback`: no device id was found in the line, so the key is `unknown`.
- `oversize`: the line exceeded the size cap and was cut.
- `cut_at_disconnect`: the line was cut off when the connection dropped.

**`reason_code`**

| Code | Meaning |
|---|---|
| `malformed_json` | Not parseable as JSON |
| `not_object` | Valid JSON, but not an object |
| `missing_field` | A required field is absent |
| `unknown_field` | A field not in the schema is present (for example `hr_bpm`) |
| `wrong_type` | A field has the wrong type |
| `out_of_range` | A value is outside the schema's range |
| `bad_pattern` | A string does not match its pattern (for example `device_id` or `ts`), or is not one of its allowed values (`activity`) |

**`outcome`** ([ADR-0002](../decisions/adr/0002-correctness-model.md))

| Value | Meaning |
|---|---|
| `O1_stored` | Stored |
| `O2_stored_late` | Stored, flagged late |
| `O3_dlq` | In the DLQ |
| `O4_dropout` | Source dropout |
| `O5_connection_gap` | Our downtime, from the ledger |
| `O6_warm_up` | Sent before the run started |
| `O7_discarded_by_reset` | Discarded by a reset |
| `O8_recovered` | Recovered by replay |
| `pipeline_loss` | Lost by our pipeline. Must be 0. |
| `unexplained` | No outcome fits. Must be 0. |

**`event`** (ingest ledger)

`connector_started`, `run_started`, `stream_connected`, `stream_disconnected`, `eviction_detected`,
`gap`, `source_stopped`, `source_unreachable`, `source_running`, `producer_drops`,
`stall_started`, `stall_ended`, `connector_stopped`
