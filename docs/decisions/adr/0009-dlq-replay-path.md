# ADR-0009: DLQ replay path

## Status

Accepted · partner 2026-10-20

Deciders: Tamir Yirga, Garima Daryani · Date: 2026-10-15

## Context

M2 asks for invalid events that can be inspected and **replayed**. F1 recovery depends
on it: renamed-field events go to the DLQ, the validation rule is updated, and the
events are replayed ([L-failures](../log.md)). The partner asked us to keep this
simple, with no special reprocessing machinery
([Oct 12 note](../../meetings/2026-10-12-partner-call.md)).

## Options

1. **An automatic retry loop** that re-validates the DLQ on a timer. Rejected. It
   loops forever on lines that are bad for good, and it hides failures from the
   operator.
2. **Replay into `valid-events` directly.** Rejected. It bypasses validation, so a
   still-bad event could reach storage.
3. **An operator-triggered re-publish to `raw-events`.** Chosen.

## Decision

- **An operator runs `pulsectl dlq replay`** (`make dlq-replay`). It selects DLQ rows
  whose `replayed_at` is empty (by run, reason or time) and re-publishes each original
  line's exact bytes (`raw_line_b64`) to `raw-events`, with the headers
  `origin=dlq_replay` and `replay_of=<dlq_id>`. It sets `replayed_at` once Kafka
  acknowledges the line, so a crash re-sends a line rather than losing it
  ([dlq-events](../../contracts/dlq-events.md#replay), [L-replay](../log.md)).
- **The replayed line goes through the validator again**, with the current rules. If
  it passes, it is stored, and its outcome becomes O8 (recovered,
  [ADR-0002](0002-correctness-model.md)). If it fails, the validator writes a new DLQ record
  whose `replay_of` points at this one. A second replay re-sends nothing.
- **The idempotent upsert makes a repeated replay harmless.**
- **For renamed fields:** the event goes to the DLQ. "Update validation" means
  adding the rename to the validator's alias map (`src/ingestion/validator/aliases.json`),
  never editing the vendored `schema.json`. Then the event is replayed. The alias map
  applies only to replayed lines; mapping live lines automatically is stretch goal S1
  ([valid-events](../../contracts/valid-events.md#rules)). That is the whole recovery.

## Consequences

- **No new data path.** A replay is just another producer on `raw-events`, so every
  downstream rule applies to it unchanged.
- **Recovery has a human in the loop.** The F1 recovery time includes the operator's
  step. It is timed and documented in the
  [test plan](../../test-plan.md#failure-scenarios).
- **Replay can only reach back as far as `dlq-events` retention** (7 days) and the
  `dlq_events` table.

## Evidence

- **Partner decision, Oct 12:** "DLQ, update validation, replay; keep it simple"
  ([meeting note](../../meetings/2026-10-12-partner-call.md)).
- **Measured:** 100 % of events in a schema-change window carry the renamed fields,
  so one rule fix recovers the whole window ([T13](../../benchmarks.md#tests)).

## Revisit when

F1 recovery by hand takes longer than 10 minutes.
