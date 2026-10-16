# ADR-0009: DLQ replay path

## Status

Draft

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

- **An operator runs `pulsectl dlq replay`.** This tool is planned and does not exist
  yet. It selects DLQ rows (by run, reason or time) and re-publishes each original raw
  line to `raw-events`, with the headers `origin=dlq_replay` and
  `replay_of=<dlq_id>`.
- **The replayed line goes through the validator again**, with the current rules. If
  it passes, it is stored, and its outcome becomes O8 (recovered,
  [ADR-0002](0002-correctness-model.md)). If it fails, it stays in the DLQ with
  `replay_count` + 1.
- **The idempotent upsert makes a repeated replay harmless.**
- **For renamed fields:** the event goes to the DLQ, the validation rule is updated,
  and the event is replayed. That is the whole recovery.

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
