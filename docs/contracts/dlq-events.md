# Contract: dlq-events

**Version:** v1 · 2026-10-29 (open questions settled, see [Decisions](#decisions-v1) and [L-contracts-v1](../decisions/log.md))
**Producer:** Ingestion (validator) · **Consumers:** Ingestion (ingest sink into the `dlq_events` table; replay)
**Decided by:** [ADR-0001](../decisions/adr/0001-ingest-boundary.md), [ADR-0009](../decisions/adr/0009-dlq-replay-path.md) (Draft), [L-failures](../decisions/log.md)

Every line that failed validation, with the reason. Nothing is dropped silently.
Bad events are counted here, can be inspected in SQL, and can be replayed after a
fix (M2).

## Topic

| Setting | Value |
|---|---|
| Name | `dlq-events` |
| Partitions | 3 |
| Retention | 7 d (`retention.ms` 604800000) |
| Key | The key of the raw line it came from (`device_id`, or `unknown`) |
| Value | One JSON object (below) |

## Value

| Field | Type | Unit | Nullable | Notes |
|---|---|---|---|---|
| `dlq_id` | string | — | no | `<source_id>:<connection_id>:<line_no>` of the line. A replay is its own producer connection (`connection_id` like `replay-0003`), so every attempt has a new, unique id. |
| `raw_line` | string | — | no | The line as text, for reading in SQL |
| `raw_line_b64` | string | — | no | The exact original bytes, base64-encoded. Replay re-publishes these bytes. |
| `reason_code` | string | — | no | The first failure ([values](data-dictionary.md#values)) |
| `rule` | string | — | no | A JSON pointer to the failed rule in `schema.json`, or `json` for a parse failure |
| `detail` | array | — | no | Every failure found: `{"reason_code", "rule", "message"}` |
| `device_id` | string | — | yes | Taken from the parsed object if it parsed, else from the byte scan ([L-keys](../decisions/log.md)), else null |
| `seq` | integer | — | yes | From the parsed object, if readable |
| `source_id` | string | — | no | Copied from the raw-events header |
| `run_id` | string | — | no | Copied from the raw-events header |
| `connection_id` | string | — | no | Copied from the raw-events header |
| `line_no` | integer | — | no | Copied from the raw-events header |
| `ingested_at` | string | UTC | no | Copied from the raw-events header |
| `origin` | string | — | no | Copied from the raw-events header |
| `replay_of` | string | — | yes | Copied from the raw-events header |
| `flags` | string | — | yes | Copied from the raw-events header |
| `validated_at` | string | UTC | no | When the validator rejected the line |
| `contract_version` | string | — | no | The schema version used |

## Rules

- **One record per rejected line.** All failures for that line go in `detail`. The
  first failure is also in `reason_code`, so counting by reason is a simple
  `GROUP BY`.
- **A renamed field fails twice.** It gives `missing_field` (for example
  `heart_rate_bpm` is absent) and `unknown_field` (`hr_bpm` is present). That double
  failure is how schema drift is recognised.
- **A value outside an allowed set is `bad_pattern`.** For example an `activity`
  that is not `rest`, `walk` or `run` gives `rule` `/properties/activity/enum`. There
  is no separate code for an enum.
- **A late event never lands here.** Being late is not a schema failure.
- **Replay semantics** are in [ADR-0009](../decisions/adr/0009-dlq-replay-path.md):
  - an operator re-publishes `raw_line` to `raw-events` with `origin=dlq_replay` and
    `replay_of=<dlq_id>`
  - if the line fails again, it returns here as a new record whose `replay_of`
    points at the previous attempt. The number of attempts is the length of that
    chain.
  - replay sends only rows whose `replayed_at` is empty, and sets it, so running
    replay twice re-sends nothing

## Examples

Truncated JSON:

```json
{"dlq_id": "emu-1:c-3f9a21bc-0001:812", "raw_line": "{\"device_id\": \"pulse-dev-006\", \"ts\":",
 "reason_code": "malformed_json", "rule": "json",
 "detail": [{"reason_code": "malformed_json", "rule": "json", "message": "Expecting value: line 1 column 37 (char 36)"}],
 "device_id": "pulse-dev-006", "seq": null, "source_id": "emu-1", "run_id": "r-20261015-180000",
 "connection_id": "c-3f9a21bc-0001", "line_no": 812, "ingested_at": "2026-10-15T18:00:40.100Z", "origin": "live",
 "replay_of": null, "flags": null, "validated_at": "2026-10-15T18:00:40.104Z", "contract_version": "4346cc5e5b88"}
```

An out-of-range value:

```json
{"dlq_id": "emu-1:c-3f9a21bc-0001:950", "raw_line": "{\"device_id\": \"pulse-dev-003\", ... \"spo2_pct\": 9999, ...}",
 "reason_code": "out_of_range", "rule": "/properties/spo2_pct/maximum",
 "detail": [{"reason_code": "out_of_range", "rule": "/properties/spo2_pct/maximum", "message": "9999 is greater than the maximum of 100"}],
 "device_id": "pulse-dev-003", "seq": 6, "...": "envelope as above"}
```

A schema-change line:

```json
{"dlq_id": "emu-1:c-3f9a21bc-0001:1203", "raw_line": "{\"device_id\": \"pulse-dev-004\", ... \"hr_bpm\": 135.0, \"spo2\": 98.7, ...}",
 "reason_code": "missing_field", "rule": "/required",
 "detail": [{"reason_code": "missing_field", "rule": "/required", "message": "'heart_rate_bpm' is a required property"},
            {"reason_code": "missing_field", "rule": "/required", "message": "'spo2_pct' is a required property"},
            {"reason_code": "unknown_field", "rule": "/additionalProperties", "message": "Additional properties are not allowed ('hr_bpm', 'spo2' were unexpected)"}],
 "device_id": "pulse-dev-004", "seq": 6, "...": "envelope as above"}
```

The `detail` messages above are what the validator writes for these lines; they
come verbatim from `jsonschema` and from Python's JSON parser.

## Decisions (v1)

The two v0 open questions, settled on 2026-10-29 ([L-contracts-v1](../decisions/log.md)):

- **One record per rejected line,** with every failure in `detail` (see [Rules](#rules)).
  The validator does this, and `tests/unit/test_validator.py` checks it on the three
  examples above.
- **`device_id` from the byte scan is used for attribution,** in the health view and in
  reconciliation. The scan was decided in [L-keys](../decisions/log.md), and malformed
  lines carry the id as text ([emulator behaviour](../emulator-behaviour.md#injected-failures-in-practice)),
  including ids above 999 ([L-ids](../decisions/log.md)). A wrong id would not hide:
  reconciliation matches each DLQ record to an anomaly in the control record, so a
  mismatch shows up as unexplained.

## Changing this contract

Follow the [change process](README.md#change-process). The ingest sink and replay owners
review.
