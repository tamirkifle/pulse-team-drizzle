# Contract: raw-events

**Version:** v0 · Proposed starting point (2026-10-15)
**Producer:** Ingestion (connector; DLQ replay is a second producer) · **Consumer:** Ingestion (validator)
**Decided by:** [ADR-0001](../decisions/adr/0001-ingest-boundary.md), [ADR-0005](../decisions/adr/0005-event-log.md), [L-keys](../decisions/log.md) (Draft)

Every line read from the emulator, unchanged. This topic is the replay source: if a
validation rule is wrong, it can be fixed and the raw lines replayed.

## Topic

| Setting | Value |
|---|---|
| Name | `raw-events` |
| Partitions | 3 |
| Retention | 24 h (`retention.ms` 86400000) |
| Key | `device_id`, found by a byte scan (see [Key](#key)) |
| Value | The raw line, byte for byte, without the trailing `\n` |
| Producer settings | `acks=all`, `enable.idempotence=true`, `linger.ms=5` |

## Key

This follows [L-keys](../decisions/log.md), which is still Draft:

1. **Scan the raw bytes** for the first match of `pulse-dev-[0-9]{3,}`. Do not parse
   JSON. This works for normal lines, truncated JSON and the emulator's garbage line,
   which all contain the device id as text.
2. **If a match is found**, the key is that id, for example `pulse-dev-002`.
3. **If no match is found**, the key is the fixed string `unknown`, and the `flags`
   header gets `key_fallback`.

**Ordering.** Kafka keeps order per key within a partition, so lines from one device
stay in arrival order within a connection. Processing relies on this
([ADR-0002](../decisions/adr/0002-correctness-model.md)).

## Headers

| Header | Type | Unit | Nullable | Notes |
|---|---|---|---|---|
| `source_id` | string | — | no | `emu-1` |
| `run_id` | string | — | no | The run this line belongs to. See [Open questions](#open-questions). |
| `connection_id` | string | — | no | One per TCP connection, for example `c-0007` |
| `line_no` | integer | — | no | Position of the line in its connection, from 1 |
| `ingested_at` | string | UTC | no | When the connector framed the complete line |
| `origin` | string | — | no | `live`, `spill` or `dlq_replay` |
| `replay_of` | string | — | yes | The `dlq_id`, set only when `origin` is `dlq_replay` |
| `flags` | string | — | yes | Comma-separated: `key_fallback`, `oversize`, `cut_at_disconnect` |

Header values are UTF-8 strings. Integers are written as decimal text.

## Examples

A normal line:

```text
key:     pulse-dev-003
headers: source_id=emu-1 run_id=r-20261015-1 connection_id=c-0001 line_no=5821
         ingested_at=2026-10-15T18:02:11.204Z origin=live
value:   {"device_id": "pulse-dev-003", "ts": "2026-10-15T18:02:11.201Z", "seq": 412, "heart_rate_bpm": 130.9, "spo2_pct": 96.6, "steps_cumulative": 14117, "skin_temp_c": 35.9, "battery_pct": 60.3, "activity": "run"}
```

A garbage line (it still carries a device id as text):

```text
key:     pulse-dev-002
headers: source_id=emu-1 run_id=r-20261015-1 connection_id=c-0001 line_no=5822
         ingested_at=2026-10-15T18:02:11.209Z origin=live
value:   NOT-JSON{{{[garbage line from device pulse-dev-002
```

A line with no device id at all:

```text
key:     unknown
headers: ... origin=live flags=key_fallback
value:   {"device_i
```

## Guarantees

- **Every line read from the socket appears here exactly once**, or is counted in the
  ledger as `producer_drops`. Nothing is dropped silently.
- **The value is never modified.** Validation happens downstream.
- **A replayed line** has `origin=dlq_replay` and `replay_of` set. It goes through
  the validator again ([ADR-0009](../decisions/adr/0009-dlq-replay-path.md)).

## Open questions

- **Who mints `run_id`?** The v0 proposal: the operator sets it for each measured
  run (`RUN_ID` in the connector's environment), and the run script calls
  `POST /profile` once the connector is connected. An alternative: the connector
  starts a new `run_id` when it sees every device restart at seq 1.
- **The silence threshold** before the connector treats a quiet socket as a
  disconnect: 15 s (boilerplate), 5 s (Gate 1 demo) or 2 s (design notes). It must
  be longer than one pass at `normal-10` and shorter than the eviction time.
- **What to do when the producer's local queue is full:** spill to a local file
  (`origin=spill`), or drop and count (`producer_drops` in the ledger).
- **The line-size cap:** 64 KB proposed. Beyond it, emit what we have with `oversize`
  and skip to the next `\n`.

## Changing this contract

Follow the [change process](README.md#change-process). The validator's owner reviews.
