# Contract: valid-events

**Version:** v1.1 · 2026-11-07: the alias map's format and reload (ING-06, [L-replay](../decisions/log.md)). v1 · 2026-10-29 (open questions settled, see [Decisions](#decisions-v1) and [L-contracts-v1](../decisions/log.md))
**Producer:** Ingestion (validator) · **Consumers:** Processing (Flink; Spark for the comparison slice only)
**Decided by:** [ADR-0001](../decisions/adr/0001-ingest-boundary.md), [ADR-0004](../decisions/adr/0004-ingestion-stack.md) (Draft), [L-schema](../decisions/log.md), [L-keys](../decisions/log.md) (Draft)

Events that passed the schema, type and range checks. Processing never has to defend
against malformed input.

## Topic

| Setting | Value |
|---|---|
| Name | `valid-events` |
| Partitions | 3 |
| Retention | 24 h |
| Key | The key of the raw line it came from (the `device_id`) |
| Value | One JSON object (below) |

## Value

| Field | Type | Unit | Nullable | Notes |
|---|---|---|---|---|
| `device_id` | string | — | no | As received |
| `ts` | string | UTC | no | Event time, as received |
| `seq` | integer | — | no | As received |
| `heart_rate_bpm` | number | beats/min | no | 45–175 |
| `spo2_pct` | number | % | no | 94–100 |
| `steps_cumulative` | integer | steps | no | ≥ 0 |
| `skin_temp_c` | number | °C | no | 33.0–37.5 |
| `battery_pct` | number | % | no | 5–100 |
| `activity` | string | — | no | `rest`, `walk` or `run` |
| `source_id` | string | — | no | Copied from the raw-events header |
| `run_id` | string | — | no | Copied from the raw-events header |
| `connection_id` | string | — | no | Copied from the raw-events header |
| `line_no` | integer | — | no | Copied from the raw-events header |
| `ingested_at` | string | UTC | no | Copied from the raw-events header |
| `origin` | string | — | no | Copied from the raw-events header |
| `replay_of` | string | — | yes | Copied from the raw-events header |
| `validated_at` | string | UTC | no | When the validator accepted the line |
| `contract_version` | string | — | no | The first 12 hex characters of the sha256 of the `schema.json` that passed it. `+a<n>` is added when alias map version n was applied, for example `4346cc5e5b88+a1`. |
| `aliases_applied` | array | — | yes | The schema names filled in by the alias map, for example `["heart_rate_bpm", "spo2_pct"]`; null when none |

All ranges come from [`schema.json`](../../emulator/schema.json). If that file
changes, the ranges change with it, and so does `contract_version`.

## Rules

- **Validation is exactly `schema.json`**, applied after the alias step below. That means:
  - all nine required fields are present
  - the types are correct
  - the ranges, the `device_id` pattern (`{3,}`) and the `ts` pattern are met
  - no additional properties are present
- **Alias step, for replayed lines only.** The validator loads a versioned alias
  map from `src/ingestion/validator/aliases.json`. That file is team-owned, outside
  the vendored `emulator/`. For a line with `origin=dlq_replay`, a known renamed
  field is mapped to its schema name before validation (for example `hr_bpm` to
  `heart_rate_bpm`, `spo2` to `spo2_pct`), and the mapped names are listed in
  `aliases_applied`. Live lines are never mapped: mapping them automatically is
  stretch goal S1. Adding a rename to this file is the "update validation" step of
  F1 ([ADR-0009](../decisions/adr/0009-dlq-replay-path.md)).
  - The file is `{"version": n, "aliases": {"hr_bpm": "heart_rate_bpm", "spo2": "spo2_pct"}}`.
    It ships empty (`version` 0). Raise `version` with every change.
  - A field is mapped only when its schema name is absent. If both are present, the
    line fails as it is.
  - The validator re-reads the file when it changes, so an edit applies to the next
    replayed line with no restart. A file it cannot read keeps the previous map.
  - A replayed line that fails again keeps its original bytes in
    [dlq-events](dlq-events.md); its `contract_version` also carries `+a<n>` when an
    alias was applied.
- **A late event is valid.** Lateness is decided by Processing in event time, not
  here ([ADR-0002](../decisions/adr/0002-correctness-model.md)).
- **A duplicate is valid.** De-duplication is done by Processing and the database
  upsert.
- **Monotonic steps are not checked here.** `schema.json` only requires
  `steps_cumulative` ≥ 0. Whether steps ever decrease is a quality check for
  Processing.

## Example

```json
{"device_id": "pulse-dev-003", "ts": "2026-10-15T18:02:11.201Z", "seq": 412,
 "heart_rate_bpm": 130.9, "spo2_pct": 96.6, "steps_cumulative": 14117, "skin_temp_c": 35.9,
 "battery_pct": 60.3, "activity": "run",
 "source_id": "emu-1", "run_id": "r-20261015-1800-3f9a21", "connection_id": "c-3f9a21bc-0001", "line_no": 5821,
 "ingested_at": "2026-10-15T18:02:11.204Z", "origin": "live", "replay_of": null,
 "validated_at": "2026-10-15T18:02:11.209Z", "contract_version": "4346cc5e5b88", "aliases_applied": null}
```

## Decisions (v1)

The two v0 open questions, settled on 2026-10-29 ([L-contracts-v1](../decisions/log.md)):

- **The original line is not copied into `valid-events`.** A line that passed is fully
  described by its parsed fields. `raw-events` keeps every line for 24 h, and a line
  that failed keeps its exact bytes in [dlq-events](dlq-events.md) (`raw_line`,
  `raw_line_b64`).
- **`validated_at` stays a field in the value,** not the Kafka `CreateTime`. Flink
  stores it in `telemetry`, and the `validate` stage delay
  ([metrics](metrics.md#delay-by-stage)) is computed from it.

## Changing this contract

Follow the [change process](README.md#change-process). The Processing pod reviews.
