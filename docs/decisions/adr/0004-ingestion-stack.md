# ADR-0004: Ingestion stack

## Status

Draft

Note: the connector's language (Python) is MVP §3's initial choice, and the partner
confirmed the stack at Gate 1. The open part of this record is the validator's
language, and it goes to the architecture review.

Deciders: Tamir Yirga, Chih-Liang Wang · Date: 2026-10-15

## Context

[ADR-0001](0001-ingest-boundary.md) splits ingestion into two services: a thin
connector and a separate validator. This record picks what each one is built with.

- **The emulator speaks plain TCP and HTTP.** Python is the team's strongest
  language ([requirements](../../requirements.md#environment)).
- **The field contract is JSON Schema.** It is the emulator's `schema.json`
  ([L-schema](../log.md)).
- **The load is light:** ≈143 ev/s ([L-rate](../log.md)).
- **The team is new to Flink.** This is risk R1 in the
  [risk register](../../risk-register.md).

## Options

Where validation runs:

1. **Inside the connector.** Rejected by [ADR-0001](0001-ingest-boundary.md). It
   puts parsing on the read path.
2. **Inside the Flink job.** Rejected. It ties the DLQ (M2) to Flink, and Flink is
   the team's biggest skill risk. If Plan B moves the core to Spark
   ([ADR-0006](0006-stream-processing-stack.md)), validation would have to move too.
3. **A separate Python service.** Chosen.

Language for the connector: Python (MVP §3). No other option was considered.

## Decision

- **Connector:** Python. It has no JSON parsing on the read path, and its Kafka
  producer is asynchronous.
- **Validator:** Python. It uses the `jsonschema` library against
  `emulator/schema.json`, read at start-up, so the contract has one copy. On top of
  the schema it checks the range bounds that `schema.json` defines, and the event
  identity.
- **Image:** both services run from one shared `pulse-py` image. Any other Python
  service uses it too (ingest sink, replay, reconciliation).

## Consequences

- One language and one image for every service in the Ingestion pod and the
  operations tools. Setup (M5) stays simple.
- If `schema.json` changes, the validator follows it without a code change. The
  vendored schema is never edited. Renamed fields are recovered on replay through a
  team-owned alias map ([ADR-0009](0009-dlq-replay-path.md)).
  `contract_version` on every valid event records which schema version passed it
  ([valid-events contract](../../contracts/valid-events.md)).
- Python's speed is not a concern at this load. If the load grows ×1000, the
  validator can be scaled out by Kafka partition.

## Evidence

- **Per-event cost:** parsing plus validation plus the seq check costs 3.3 µs in
  CPython, ≈300k ev/s per core. That is about 2,000 times the planned 143 ev/s
  ([T27](../../benchmarks.md#tests)).

## Revisit when

- Validator consumer lag goes above 1 s at `soak-200`, or
- Plan B moves processing off Flink and the validator could be merged into the new
  engine.
