# Contracts

A contract is what one pod promises the next one at a seam: the topic, key, message
shape, table or metric, and its meaning. With the contracts and their example
messages written down, each pod can build and test its part before its upstream pod
exists.

## Seam map

```mermaid
flowchart LR
  EMU["Emulator<br/>(vendored)"]
  CON["Connector<br/>Ingestion"]
  VAL["Validator<br/>Ingestion"]
  FLK["Flink<br/>Processing"]
  SNK["Ingest sink<br/>Ingestion"]
  REC["Reconciliation<br/>Processing"]
  DB[("TimescaleDB<br/>Storage & Serving")]
  GRA["Grafana<br/>Storage & Serving"]
  PRO["Prometheus<br/>Reliability/DevOps"]

  EMU -- "source.md" --> CON
  CON -- "raw-events.md" --> VAL
  CON -- "ingest-ledger.md" --> REC
  CON -- "ingest-ledger.md" --> SNK
  VAL -- "valid-events.md" --> FLK
  VAL -- "dlq-events.md" --> SNK
  FLK -- "database.md" --> DB
  SNK -- "database.md" --> DB
  REC -- "database.md" --> DB
  DB -- "dashboards.md" --> GRA
  CON & VAL & FLK -- "metrics.md" --> PRO
  PRO -- "dashboards.md" --> GRA
```

## Ownership

The **producing pod owns the seam**. It writes the contract and keeps its output
conforming to it. The consuming pod builds against the contract, not against the
producer's code.

## Change process

A contract changes like code:

1. **Open a PR** that states the use case and the reason for the change.
2. **A member of the consuming pod reviews it.**
3. **A breaking change also needs an ADR or a decision-log row.** A breaking change
   is a renamed or removed field, a changed type or key, or a changed meaning.
4. **Bump the `Version:` line** of the contract.

## Status

Every contract is at **v1** (X-02, #38); `raw-events` and `ingest-ledger` are at v1.1 (ING-09, #14). Each one ends with **Decisions (v1)**, the
answers to its v0 open questions.

| contract | version |
|---|---|
| [data-dictionary.md](data-dictionary.md) | v1 · 2026-10-29 |
| [source.md](source.md) | v1 · 2026-10-29 |
| [raw-events.md](raw-events.md) | v1.2 · 2026-11-02 (run checked after every reconnect) |
| [ingest-ledger.md](ingest-ledger.md) | v1.2 · 2026-11-02 (watchdog and `gap` records) |
| [valid-events.md](valid-events.md) | v1 · 2026-10-29 |
| [dlq-events.md](dlq-events.md) | v1 · 2026-10-29 |
| [database.md](database.md) | v1.2 · 2026-11-02 (`run_id` in the `ingest_ledger` key) |
| [dashboards.md](dashboards.md) | v1 · 2026-10-21, live counts changed 2026-10-29 |
| [metrics.md](metrics.md) | v1 · 2026-10-29 |

A pod may amend its own contract when it has a reason. For example, Storage &
Serving may change a table shape for a query it needs. Follow the change process
when you do.

A new open question goes in an **Open questions** section of its contract. Settle it
in the PR that answers it, and bump the version.

## Index

| contract | seam | producer → consumer |
|---|---|---|
| [data-dictionary.md](data-dictionary.md) | Every field at every layer, with lineage | — |
| [source.md](source.md) | The emulator's interface, as observed | Emulator → Ingestion |
| [raw-events.md](raw-events.md) | Every raw line, unchanged, with headers | Ingestion (connector, replay) → Ingestion (validator) |
| [ingest-ledger.md](ingest-ledger.md) | Connections, disconnects, evictions, gaps | Ingestion → Processing (reconciliation), health view |
| [valid-events.md](valid-events.md) | Parsed, validated events | Ingestion (validator) → Processing (Flink, Spark) |
| [dlq-events.md](dlq-events.md) | Rejected lines with reasons | Ingestion (validator) → Ingestion (ingest sink, replay) |
| [database.md](database.md) | The eight tables and the view queries | Processing, Ingestion → Storage & Serving |
| [metrics.md](metrics.md) | Prometheus metric names and labels | All pods → Reliability/DevOps |
| [dashboards.md](dashboards.md) | The two Grafana views and the history panel | Storage & Serving → users |
