# ADR-0002: Correctness model

## Status

Accepted · partner 2026-10-12, 2026-10-15

Deciders: Garima Daryani, Yiting Chen, Tamir Yirga · Date: 2026-10-12

## Context

M1 asks for zero unexplained events, and FR4 asks that every event be accounted for
against the control record ([requirements](../../requirements.md#metrics)). What
makes that hard:

- **Dropouts** leave seq gaps at the source.
- **Late events** arrive 4–8 s late, out of order.
- **Duplicates** can appear from producer retries, Flink restarts and DLQ replays.
- **Warm-up.** Events are sent before we connect.
- **Run boundaries.** `POST /profile` restarts every device at `seq` 1, and a seeded
  restart replays identical values
  ([warm-up and run start](../../emulator-behaviour.md#warm-up-and-run-start)).
- **Approximate timing.** The control record's window times are approximate
  ([control-record timing](../../emulator-behaviour.md#control-record-timing)).

## Options

- **Exactly-once Kafka sink.** Rejected. It commits only at checkpoints, so readers
  see data up to one checkpoint interval late, and that breaks the 5 s budget (M3).
- **At-least-once delivery, Flink dedup and an idempotent upsert.** Chosen.
- **Drop late events.** Rejected. A dropped late event is an unexplained loss.
- **Flag late events and keep them.** Chosen.
- **`ON CONFLICT DO NOTHING` vs `DO UPDATE`.** `DO UPDATE` was chosen in the brief
  the partner approved. A replayed, corrected event can then overwrite the row it
  replaces.
- **Key the identity by (device, seq) only.** Rejected. Seq restarts at 1 on every
  run, and seeded restarts repeat values.

## Decision

**Identity.** Every event is identified by **`(source_id, run_id, device_id, seq)`**.

**Run.** A run starts at `POST /profile`, which resets every device to seq 1. Events
before it are warm-up. Never re-profile during a run. Every `POST /profile` starts a
new `run_id`. How the id is minted, and how each device's lines switch to it, is the v0
rule in the [raw-events contract](../../contracts/raw-events.md#runs) (Draft). Seq
tracking, gaps and duplicates are all computed per `(source_id, run_id, device_id)`.

**Duplicates.** Delivery is at-least-once. Flink drops duplicates it has already
seen. The database write is an idempotent upsert on the identity
(`ON CONFLICT DO UPDATE`).

**Late events.** The lateness bound is **10 s** in event time. The watermark is
max `ts` seen − 10 s. An event with `ts` below the watermark is **stored with
`is_late` set, never dropped**.

**Ordering.** Per-device order on Kafka is required, because Flink's seq tracking
assumes it. Both candidate keys provide it: the draft diagram's `source_id` key and
the proposed `device_id` key ([L-keys](../log.md), Draft).

**Outcomes.** Every expected seq of a run gets **exactly one** outcome:

| Outcome | Meaning | Evidence |
|---|---|---|
| O1 Stored | A valid event, on time | the row |
| O2 Stored, late | A valid event below the watermark, flagged | the row and its flag |
| O3 DLQ | Failed validation | the DLQ row and the control record (`seq_replaced`) |
| O4 Dropout | The seq lies inside the control record's `first_missing_seq … last_missing_seq` | the control record |
| O5 Connection gap | Sent while the ingest ledger shows us down | the ingest ledger |
| O6 Warm-up | Sent before the run started | the run start |
| O7 Discarded by reset | The control record lists it as held late, then a reset came before its delay passed (not yet measured) | the control record |
| O8 Recovered | Was O3; replayed and stored with `origin = dlq_replay` | the DLQ row and the stored row |
| ✗ Pipeline loss | In `raw-events`, but neither stored nor in the DLQ. Must be 0. | raw vs DB |
| ✗ Unexplained | None of the above. Must be 0, or M1 fails. | — |

**Classification.** Classify each event by its own fields and seq gaps, and match it
by (device, seq). Use control-record window times only to cross-check.

**Where it runs.** Flink tracks seq, gaps and late flags live. A reconciliation job
assigns the outcomes after each run.

## Consequences

- **A repeated replay or a restart cannot double-store a row.** Duplicates are
  counted, not stored.
- **Seq tracking in Flink is per (source_id, run_id, device_id).** It needs per-device order on
  Kafka, so the key rule becomes a contract that Ingestion and Processing share.
- **The renamed-field case flows naturally:** O3, then a validation fix, then replay,
  then O8 ([ADR-0009](0009-dlq-replay-path.md)).
- **Draft:** the `run_id` rule itself (who mints it, and the per-device switch) is in
  the [raw-events contract](../../contracts/raw-events.md#runs).

## Evidence

- **`combined`, 3 runs:** every missing seq was explained, and 0 were unexplained
  ([T37](../../benchmarks.md#tests)).
- **Overload:** 104 missing = 53 dropout + 51 malformed
  ([T39](../../benchmarks.md#tests)).
- **Late events** arrive 4.0–7.72 s late under the defaults, inside the 10 s bound
  ([T15](../../benchmarks.md#tests), [T23](../../benchmarks.md#tests),
  [T37](../../benchmarks.md#tests)).
- **Seq resets and identical replays** after a profile change or a seeded restart
  ([T07](../../benchmarks.md#tests), [T35](../../benchmarks.md#tests)).
- **Control-record timing:** `schema_reverted` is logged ≈0.9 s late
  ([T38](../../benchmarks.md#tests)).
- **Partner decisions:** the 10 s bound and `POST /profile` were approved on Oct 12
  and confirmed on Oct 15 ([meeting note](../../meetings/2026-10-12-partner-call.md)).

## Revisit when

- Reconciliation shows a seq with no outcome, or
- the 10 s bound flags more than 1 % of a clean run as late.
