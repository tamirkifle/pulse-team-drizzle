# Contract: raw-events

**Version:** v1 · Settled by Chih-Liang Wang (2026-10-20), reviewed by Processing in X-02 (#38)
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

**Partitioner.** The connector uses `confluent-kafka` (librdkafka), default
`consistent_random`. ING-06's DLQ replay runs from the same shared `pulse-py`
image and the same client library, so it hashes keys identically — no pinning
needed. Revisit only if a non-Python producer ever writes to `raw-events`.

## Headers

| Header | Type | Unit | Nullable | Notes |
|---|---|---|---|---|
| `source_id` | string | — | no | `emu-1` |
| `run_id` | string | — | no | The run this line belongs to. See [Runs](#runs). |
| `connection_id` | string | — | no | One per TCP connection, prefixed with the connector instance so it stays unique across restarts, for example `c-3f9a21bc-0007` |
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
headers: source_id=emu-1 run_id=r-20261015-180000 connection_id=c-3f9a21bc-0001 line_no=5821
         ingested_at=2026-10-15T18:02:11.204Z origin=live
value:   {"device_id": "pulse-dev-003", "ts": "2026-10-15T18:02:11.201Z", "seq": 412, "heart_rate_bpm": 130.9, "spo2_pct": 96.6, "steps_cumulative": 14117, "skin_temp_c": 35.9, "battery_pct": 60.3, "activity": "run"}
```

A garbage line (it still carries a device id as text):

```text
key:     pulse-dev-002
headers: source_id=emu-1 run_id=r-20261015-180000 connection_id=c-3f9a21bc-0001 line_no=5822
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

## Runs

Every `POST /profile` starts a new run, and the run needs its own
`run_id`, or a new run's seq 1… would collide with the old run's rows.

1. **One command starts a run.** `pulsectl run start --profile soak-200`:
   - mints `run_id` (`r-YYYYMMDD-HHMMSS`)
   - announces it to the connector (`POST /run` on the connector's admin API)
   - calls the emulator's `POST /profile`

   Nobody calls `POST /profile` directly.
2. **The connector writes `run_started`** to the ingest ledger, with `run_id` and
   `previous_run_id`.
3. **Each device switches to the new run on its own seq reset.** After `run_started`,
   a device's lines keep the previous `run_id` until that device sends a line whose
   byte-scanned `seq` is lower than its last seen seq *and* ≤ 3. From that line on,
   the device uses the new `run_id`. So old-run stragglers keep their own run. A late
   old-run event has a lower seq too, but it is above 3 once the run is under way.
4. **Lines with no readable device or seq** get the newest `run_id`.
5. **Before the first `run_started`,** `run_id` is `warmup`. Those events are outcome
   O6.

## Settled (was open in v0)

- **The per-device switch rule.** Confirmed by Chih-Liang Wang: `≤ 3` stands, with
  no implementation evidence yet to contradict it — ING-09 is where `POST /run`
  and the switch logic actually get built, and it is the implementer's job to
  flag it back here if `≤ 3` races the first new-run lines in practice.
- **The silence threshold**: **15 s**, matching the connector's
  `SILENCE_TIMEOUT_S` default. Longer than one pass at `normal-10`, shorter than
  the eviction time.
- **The producer's local queue full:** drop and count only (`producer_drops` in
  the ledger). No `origin=spill` path — not building it unless a measured run
  shows drops that matter.
- **The line-size cap:** 64 KB, matching the connector's `MAX_LINE`. Beyond it,
  emit what we have with `oversize` and skip to the next `\n`.
- **Partitioner pinning** (raised in ING-02's review): resolved above under
  [Key](#key) — no pin needed while every `raw-events` producer is
  `confluent-kafka`.

## Changing this contract

Follow the [change process](README.md#change-process). The validator's owner reviews.
