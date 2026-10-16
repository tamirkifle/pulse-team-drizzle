# ADR-0005: Event log

## Status

Accepted · partner 2026-10-15

What the partner approved on Oct 15 is the component choice: Kafka, in KRaft mode, in the
deployment view. The parameters below (partitions, retention, listeners, memory
limit) are team Draft, and they go to the architecture review with the other Draft items.

Deciders: Tamir Yirga, Aryan Singh · Date: 2026-10-12

## Context

The emulator never resends ([no resend](../../emulator-behaviour.md#no-resend)), so
every raw line must be durable before anything else touches it. The log must also
meet four more needs:

- A slow or restarting consumer must not lose data (FR1).
- Corrected DLQ events must be replayable (M2).
- The comparison engine must read the same input as the main engine (M6), without
  becoming a second reader of the emulator.

## Options

- **Apache Kafka** in KRaft mode, which needs no ZooKeeper. Chosen (MVP §3).
- **Redpanda.** Used in an early draft. Rejected: Kafka was the initial choice in MVP §3,
  confirmed with the deployment view on Oct 15, and it is what Flink's and Spark's connectors are built and
  documented against.
- **No broker.** Rejected. A restart or a slow reader loses data, and there is
  nothing to replay from.

## Decision

- **Broker:** `apache/kafka:3.9.0`, KRaft mode, a single broker, replication
  factor 1, one Compose network ([ADR-0008](0008-deployment.md)).
- **Topics**, created by `infra/kafka/create-topics.sh`:

| Topic | Partitions | Retention | Holds |
|---|---|---|---|
| `raw-events` | 3 | 24 h | Every raw line, unchanged. The replay source. |
| `ingest-ledger` | 1 | 24 h | Connector connects, disconnects, evictions and gaps |
| `valid-events` | 3 | 24 h | Events that passed schema, type and range checks |
| `dlq-events` | 3 | 7 d | Rejected events, each with a reason |

- **Keys:** the [L-keys](../log.md) rule (per-device order on the data topics).
- **Listeners:** `kafka:9092` inside the Compose network. `localhost:29092` from the
  host is pending on the boilerplate PR.
- **Message contracts:** [raw-events](../../contracts/raw-events.md),
  [ingest-ledger](../../contracts/ingest-ledger.md),
  [valid-events](../../contracts/valid-events.md),
  [dlq-events](../../contracts/dlq-events.md).

## Consequences

- **One broker means no broker fail-over.** That is acceptable for one laptop.
  A 3-broker setup is a stretch goal.
- **24 h of raw retention bounds how far back a replay can reach.** Fixing a rule
  and replaying must happen within a day.
- **Spark reads `valid-events` like Flink does**, so the comparison costs the
  emulator nothing.

## Evidence

- **Footprint:** Kafka idles at 431 MB, within its 1 GB limit
  ([T41](../../benchmarks.md#tests)).
- **Extra direct readers lower the emulator's ceiling**, so only the connector reads
  it ([T28](../../benchmarks.md#tests)).
- **Retention sizing:** 200 ev/s × 193 B × 7 d ≈ 23 GB of raw data, so raw retention
  stays at 24 h ([design insights](../../emulator-behaviour.md#design-insights)).

## Revisit when

- Broker memory goes above its 1 GB limit, or
- a replay needs raw lines older than 24 h.
