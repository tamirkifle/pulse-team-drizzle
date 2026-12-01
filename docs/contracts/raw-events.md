# Contract: raw-events

**Version:** v1.4 · 2026-11-16: a device not heard in a run started by `reconnect_check` joins the next run (#94). v1.3 · 2026-11-07: the headers of a replayed line (ING-06, [L-replay](../decisions/log.md)). v1.2 · 2026-11-02: the run is also checked after every reconnect, `cause = reconnect_check` (ING-03, [L-ledger-gaps](../decisions/log.md)). v1.1 · 2026-11-01: the connector finds runs in the stream and mints `run_id` (ING-09, [L-runs-detected](../decisions/log.md)). v1 settled by Chih-Liang Wang (2026-10-20), reviewed by Processing in X-02 (#38)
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

This follows [L-keys](../decisions/log.md), a team decision:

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

### Replays

`pulsectl dlq replay` is the second producer ([dlq-events](dlq-events.md#replay)). The
value is the line's original bytes, and the key is the same byte scan. The headers:

| Header | On a replayed line |
|---|---|
| `source_id`, `run_id` | The original line's. The event stays in its run, so its `seq` is matched there. |
| `connection_id` | One per replay run: `replay-YYYYMMDD-HHMM-<6 hex>` (UTC), for example `replay-20261107-1922-a7f3c2` |
| `line_no` | Position in that replay run, from 1 |
| `ingested_at` | The original line's: when the connector first framed it. The replay time is `replayed_at` and `validated_at`. |
| `origin` | `dlq_replay` |
| `replay_of` | The `dlq_id` being replayed |
| `flags` | The original line's: they describe the bytes |

## Examples

A normal line:

```text
key:     pulse-dev-003
headers: source_id=emu-1 run_id=r-20261015-1800-3f9a21 connection_id=c-3f9a21bc-0001 line_no=5821
         ingested_at=2026-10-15T18:02:11.204Z origin=live
value:   {"device_id": "pulse-dev-003", "ts": "2026-10-15T18:02:11.201Z", "seq": 412, "heart_rate_bpm": 130.9, "spo2_pct": 96.6, "steps_cumulative": 14117, "skin_temp_c": 35.9, "battery_pct": 60.3, "activity": "run"}
```

A garbage line (it still carries a device id as text):

```text
key:     pulse-dev-002
headers: source_id=emu-1 run_id=r-20261015-1800-3f9a21 connection_id=c-3f9a21bc-0001 line_no=5822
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

Every `POST /profile` starts a new run, and so does an emulator restart: both send
every device back to seq 1. The run needs its own `run_id`, or a new run's seq 1…
would collide with the old run's rows.

**The connector finds each run in the stream.** Inside one run, a device's `seq` and
`ts` rise together; a late event has both lower. Only a new run makes `seq` fall
(or repeat) while `ts` rises. The connector reads `device_id`, `seq` and `ts` with byte scans (no
JSON parse) and decides each line's run per device, in this order:

| The line | `run_id` |
|---|---|
| No readable device | The newest run |
| A device seen for the first time | The newest run |
| No readable `seq` or `ts` (a `seq` must be an integer followed by `,` or `}`, so a line cut inside its `seq` is unreadable; a `ts` must match the schema's pattern) | The device's current run |
| `ts` older than the device's reset line, `seq` at or above the reset line's | The device's previous run: an old-run straggler |
| The device's first line since a `reconnect_check`, a later run has started since, and `ts` at or after that run's first line | The newest run. The device was not heard in the `reconnect_check` run (see [After every reconnect](#runs)), so it shows no reset line. |
| `seq` at or below the highest `seq` seen for the device **and** `ts` newer than the newest `ts` seen for it (only a line whose `ts` is at or after the newest raises them, so a late event or an old-run straggler changes neither) | **A reset.** The device was on the newest run: the connector mints a new run and writes `run_started`. It was on an older run: it joins the newest. |
| Anything else | The device's current run |

- **`run_id`** is `r-YYYYMMDD-HHMM-<6 hex>` (UTC, the connector's clock), for
  example `r-20261101-1711-a7f3c2`. The random part makes the id name the run, not
  its start time. Before the first run, `run_id` is `warmup`: those events are
  outcome O6.
- **A late event of the new run** that arrives after a later new-run line started
  the run (its `seq` is below the reset line's) stays in the new run.
- **`run_started`** is written to the ingest ledger before the first line of the new
  run ([ingest-ledger](ingest-ledger.md)).
- **Starting a run:** `pulsectl run start --profile soak-200` (or
  `make run-start PROFILE=soak-200`) calls `POST /profile`, waits for `run_started`
  and prints the `run_id`. A direct `POST /profile` is found the same way.
- **On restart** the connector reads the last `run_started` of its `source_id` from
  the ingest ledger and continues that run. If the control record holds a `profile`
  entry newer than that run's `first_ts`, it starts a new run with
  `cause = restart_check`. It also reads each device's last `seq` and `ts` in that run
  from the tail of `raw-events`, so a device's first line is judged against them.
- **After every reconnect** the connector checks whether the run changed while it was
  away, because a device whose new `seq` already passed its old one shows no reset
  line. A new emulator process (`events_emitted` fell) or a `profile` entry newer than
  the run's `first_ts` moves every device to a new run at once, with
  `cause = reconnect_check`. A device not heard in that run (the new profile has
  fewer devices, or the device is in a dropout) joins the newest run on its next
  line, if a later run has started by then.

**Limits.**

- A device that is silent (a dropout) across a profile change, in a run so short
  that its new-run `seq` passes its old one before it is heard again, is not seen to
  reset.
- After a `reconnect_check`, a device not yet heard in that run whose first line
  of a later run arrives before any heard device resets stays in the
  `reconnect_check` run for that whole later run. It needs a second profile change
  within about one pass of the reconnect, or every device of that run silent at
  once (each pass sends devices in id order).
- Stragglers are kept for the previous run only. Late events arrive within 10 s
  ([emulator behaviour](../emulator-behaviour.md)), so this needs two profile
  changes within 10 s to matter.
- A profile change made while the connector is down, before any run was started,
  is not found: the emulator logs a `profile` entry at its own launch too.
  `pulsectl run start` exits 1 when no `run_started` arrives.
- After a connector restart, a device missing from the `raw-events` tail (silent for
  the last 60 s) has no baseline: if its first line is an old-run late event, its next
  new-run line reads as a reset and starts an extra run. It needs a restart within
  10 s of a profile change.
- The restore reads `ingest-ledger`, which keeps 24 h. A connector restart more than
  24 h after the run's `run_started` restores `warmup`.

## Settled (was open in v0)

- **The per-device switch rule.** v1 switched a device on a `seq` lower than its
  last *and* ≤ 3, after an announced run. ING-09 measured it on the emulator and
  replaced it in v1.1 (see [Runs](#runs)): old-run late events arrive after their
  device's reset, and new-run late events with `seq` 1 pass the `≤ 3` test.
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
