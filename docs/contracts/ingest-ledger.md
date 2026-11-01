# Contract: ingest-ledger

**Version:** v1.1 · 2026-11-01: `run_started` is written when the connector finds a new run (ING-09). v1 settled by Chih-Liang Wang (2026-10-20), reviewed by Processing in X-02 (#38)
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
| `stream_connected` | A TCP connection delivers its first line | `down_s` and `reason` (the reason for the previous disconnect), on a reconnect |
| `stream_disconnected` | The connector closes or loses the connection | `reason`, `disconnected_at`, `evicted_at` (if the watchdog saw an eviction first) |
| `eviction_detected` | `connected_clients` drops below `clients_when_connected` while we are quiet | `connected_clients`, `clients_when_connected`, `events_emitted` |
| `gap` | A few seconds after a reconnect: what we missed | `disconnected_at`, `evicted_at`, `reconnected_at`, `outage_s`, `devices_with_gap`, `missing_events`, `devices_seq_restarted`, `devices_not_seen_again`, `missing` |
| `source_stopped` | `/status` reports `running: false` | — |
| `source_unreachable` | `/status` does not answer | — |
| `source_running` | The source is back after one of the two events above | — |
| `producer_drops` | The count of locally dropped lines changed | `drops_total` |
| `stall_started` | Test only: an injected reader stall begins | `seconds` |
| `stall_ended` | Test only: the stall ends | — |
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

## How consumers use it

- **Reconciliation:** every seq inside a `gap` record's `missing` ranges becomes
  outcome O5, with the gap as its `evidence`.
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

## Changing this contract

Follow the [change process](README.md#change-process). The reconciliation owner
reviews.
