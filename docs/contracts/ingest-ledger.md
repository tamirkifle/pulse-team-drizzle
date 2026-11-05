# Contract: ingest-ledger

**Version:** v1.2 · 2026-11-02: the watchdog and `gap` records (ING-03): `reason` is a code with the text in `detail`, `gap` gets `not_seen_after` and one record per run, `stall_*` are not written ([L-ledger-gaps](../decisions/log.md)). v1.1 · 2026-11-01: `run_started` is written when the connector finds a new run (ING-09). v1 settled by Chih-Liang Wang (2026-10-20), reviewed by Processing in X-02 (#38)
**Producer:** Ingestion (connector) · **Consumers:** Processing (reconciliation), Storage & Serving (health view)
**Decided by:** [ADR-0001](../decisions/adr/0001-ingest-boundary.md), [ADR-0002](../decisions/adr/0002-correctness-model.md)

The life of the connector and its connections, but never single events: a few
records per run. Without it, a gap across all devices cannot be told apart from
pipeline loss, so it would count as unexplained and fail M1. With it, those seqs
become outcome O5 (connection gap).

## Topic

| Setting | Value |
|---|---|
| Name | `ingest-ledger` |
| Partitions | 1, so the order of the topic is the order of events |
| Retention | 24 h |
| Key | `source_id` |
| Value | One JSON object per ledger event |

## Fields on every event

| Field | Type | Unit | Nullable | Notes |
|---|---|---|---|---|
| `event` | string | — | no | One of the event types below |
| `source_id` | string | — | no | `emu-1` |
| `run_id` | string | — | no | The current run |
| `logged_at` | string | UTC | no | When the connector wrote the event |
| `connection_id` | string | — | yes | The current or last connection, if any |

## Event types

| event | When | Extra fields |
|---|---|---|
| `connector_started` | The process starts | — |
| `run_started` | The connector found a new run ([raw-events](raw-events.md#runs)), before the first line of that run | `previous_run_id`, `first_ts`, `first_device`, `cause` |
| `stream_connected` | A TCP connection delivers its first line | `down_s` and `reason` (the reason for the previous disconnect), on a reconnect and on the first connection after a connector restart |
| `stream_disconnected` | The connector closes or loses a connection that delivered a line. A refused connect writes nothing. | `reason`, `detail`, `disconnected_at`, `evicted_at` (if the watchdog saw an eviction first) |
| `eviction_detected` | `connected_clients` drops below `clients_when_connected` while we are quiet | `connected_clients`, `clients_when_connected`, `events_emitted` |
| `gap` | 10 s after every reconnect (sooner if the connection drops first): what we missed. One record per run ([gaps](#gaps)). | `disconnected_at`, `evicted_at`, `reconnected_at`, `outage_s`, `devices_with_gap`, `missing_events`, `devices_seq_restarted`, `devices_not_seen_again`, `missing`, `not_seen_after` |
| `source_stopped` | `/status` reports `running: false` | — |
| `source_unreachable` | `/status` does not answer | — |
| `source_running` | The source is back after one of the two events above | — |
| `producer_drops` | The count of locally dropped lines changed | `drops_total` |
| `stall_started` | Not written. T1.3 stops the connector container instead (`docker compose pause`), as the test plan says. | — |
| `stall_ended` | Not written (see `stall_started`) | — |
| `connector_stopped` | SIGTERM; written after the producer is flushed | `drops_total` |

## Example

```json
{"event": "gap", "source_id": "emu-1", "run_id": "r-20261015-1800-3f9a21", "logged_at": "2026-10-15T18:05:02.410Z",
 "connection_id": "c-3f9a21bc-0002", "disconnected_at": "2026-10-15T18:04:58.002Z",
 "evicted_at": "2026-10-15T18:04:12.880Z", "reconnected_at": "2026-10-15T18:04:59.390Z",
 "outage_s": 46.5, "devices_with_gap": 200, "missing_events": 7012,
 "devices_seq_restarted": 0, "devices_not_seen_again": 0,
 "missing": {"pulse-dev-001": [5120, 5154], "pulse-dev-002": [5119, 5153]}}
```

The `missing` map is cut short here. A real event lists every device that has a gap.

## Reasons

`reason` on `stream_disconnected` (and on the next `stream_connected`) is one of
these codes; `detail` carries the connector's own text. The first five are also the
`reason` label of `pulse_connector_reconnects_total` ([metrics](metrics.md#labels)).

| reason | When |
|---|---|
| `evicted` | The watchdog saw `connected_clients` fall below `clients_when_connected`, we had been quiet for 2 s, and the source kept emitting |
| `silent` | No bytes for 15 s and no eviction seen (the watchdog could not tell) |
| `source_closed` | The emulator closed the socket |
| `source_stopped` | The emulator closed it and `/status` says `running: false` |
| `error` | Anything else |
| `connector_stopped` | SIGTERM. Not counted in the metric. |
| `test_disconnect` | Test only (T1.7): `SIGUSR2` with `CONNECTOR_TEST_HOOKS=1` drops the connection for 5 s. Not counted in the metric. |
| `connector_restarted` | On `stream_connected` only: the first connection of a new connector process |

## Gaps

What the connector can see, and what it puts in a `gap` record:

- **Per device, the range is `[last + 1, first − 1]`.** `last` is the highest in-order
  `seq` before the outage. `first` is the lowest `seq` made after the emulator
  registered the new connection: every such event reaches us, at once or, if held
  late, a few seconds later. A late line made before we registered carries an older
  `ts`, so it never counts as `first`. The registration moment is read off the
  emulator's own clock (the oldest `ts` among the connection's first lines, leaving
  out lines held late), never ours.
- **After a connector restart** `last` comes from the tail of `raw-events` (the last
  60 s, live lines of this source), and the outage starts at the last line there, or at
  the `stream_disconnected` a clean stop wrote.
- **One record per run.** A device whose `seq` restarted across the outage (an emulator
  restart or a profile change) counts in `devices_seq_restarted`, and its range
  `[1, first − 1]` is in the new run's record. After a profile change its old run's
  tail is unknown, so the old run's record has it in `not_seen_after`. After an
  emulator restart nothing of the old run was sent while we were away, and a device
  the new emulator does not have is left out. A late old-run line that arrives after
  the reconnect does not hide a device's new-run range.
- **`not_seen_after`** `{device: last}`: a device we cannot bound. It was not seen
  again inside the 10 s (a dropout that outlasts it, or a device that is gone), or
  only its late lines were. Seqs above `last` for that device are not in `missing`.
- **A range can hold a seq that was stored anyway:** a late event made during the
  outage but released after the reconnect. The stored row is the evidence for it.
- **`evicted_at` is when the watchdog saw the drop.** If the connector process itself
  was stopped (as in T1.3), that is after it resumed, so `outage_s` reads short. The
  ranges are exact either way: they come from seqs, not from times.

## How consumers use it

- **Reconciliation:** every seq inside a `gap` record's `missing` ranges becomes
  outcome O5, with the gap as its `evidence`, unless it has a stored row. A device in
  `not_seen_after` is bounded by the control record (a dropout's
  `first_missing_seq`) instead. Open for Processing: see below.
- **Health view**, through the `ingest_ledger` table ([database](database.md#ingest_ledger)):
  - disconnect count
  - total down time
  - time since the last `stream_connected`
  - `drops_total`, which must stay 0

## Settled (was open in v0)

- **Event names and fields**, confirmed by Chih-Liang Wang against the current
  connector: the five event types the connector already emits
  (`connector_started`, `stream_connected`, `stream_disconnected`,
  `producer_drops`, `connector_stopped`) keep their names and fields as written
  above, including `logged_at` in place of the Gate 1 demo's `ts`. The remaining
  eight (`run_started`, `eviction_detected`, `gap`, `source_stopped`,
  `source_unreachable`, `source_running`, `stall_started`, `stall_ended`) are
  confirmed as the target shape for ING-03 and ING-09 to build against.
  `run_started` is built (ING-09, v1.1) and gained `first_ts`, `first_device` and
  `cause`.
- **A crashed connector cannot write `stream_disconnected`.** Accepted: the next
  `connector_started` closes the open interval, and the interval starts at the
  last line of that source in `raw-events`. ING-03 implements this.

## Open for Processing (PRC-05)

The connector cannot settle these; reconciliation decides them.

- **Outcome order.** [ADR-0002](../decisions/adr/0002-correctness-model.md) gives each
  seq exactly one outcome but no order. A seq can be both in a gap range and stored
  (a late release, above), or in a range and a dropout (a dropout that ends inside the
  10 s). Proposed: stored, then DLQ, then dropout, then gap.
- **A late event released while we were down.** The emulator sends a held event only
  to the clients connected when it is released. If that is during an outage, the seq
  is below `last` and in no range. Proposed: a control-record `late` entry whose
  `ts + delay_s` falls inside a gap's outage (`evicted_at` or `disconnected_at` to
  `reconnected_at`) is O5 too.

## Changing this contract

Follow the [change process](README.md#change-process). The reconciliation owner
reviews.
