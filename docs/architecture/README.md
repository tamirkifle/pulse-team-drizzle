# Pulse Architecture

How Pulse moves wearable telemetry from the emulator to a live view, and why each part
is there. Owner: Aryan Singh (Reliability / DevOps).

## Pipeline

Solid lines are the live data path. Dashed lines are the comparison, metrics and
on-demand operations. Red is the path rejected events take.

```mermaid
flowchart LR
  EMU["<b>Pulse Emulator</b><br/>black box"]
  CON["<b>TCP Connector</b><br/>never blocks · watchdog"]
  VAL["<b>Validator</b><br/>schema · type · range"]
  FLINK["<b>Flink</b><br/>event time · late flag · dedup"]
  SPARK["<b>Spark</b><br/>comparison only"]
  SINK["<b>DLQ Sink</b>"]
  DB[("<b>TimescaleDB</b>")]
  GRAF["<b>Grafana</b><br/>analyst + ops views"]
  PROM["<b>Prometheus</b><br/>scrapes /metrics"]

  RAW(["Kafka · <b>raw-events</b>"])
  LEDGER(["Kafka · <b>ingest-ledger</b>"])
  VALID(["Kafka · <b>valid-events</b>"])
  DLQ(["Kafka · <b>dlq-events</b>"])
  subgraph OPS["Operations · on demand"]
    REPLAY["<b>DLQ Replay</b>"]
    RECON["<b>Reconciliation</b><br/>control record vs raw, ledger, DB"]
  end

  EMU -- "TCP :9000" --> CON
  CON --> RAW --> VAL
  CON --> LEDGER
  VAL -- valid --> VALID --> FLINK
  VAL -- invalid --> DLQ --> SINK
  VALID -.-> SPARK
  FLINK -- "upsert (source, run, device, seq)" --> DB
  SINK --> DB
  DB --> GRAF
  PROM -.-> GRAF
  DLQ -.-> REPLAY -. "re-publish" .-> RAW
  DB -.-> RECON

  classDef source  fill:#64748b22,stroke:#64748b,stroke-width:2px
  classDef ingest  fill:#3b82f622,stroke:#3b82f6,stroke-width:2px
  classDef topic   fill:#f9731622,stroke:#f97316,stroke-width:2px
  classDef dlq     fill:#ef444422,stroke:#ef4444,stroke-width:2px
  classDef process fill:#22c55e22,stroke:#22c55e,stroke-width:2px
  classDef store   fill:#a855f722,stroke:#a855f7,stroke-width:2px
  classDef serve   fill:#14b8a622,stroke:#14b8a6,stroke-width:2px
  classDef ops     fill:#94a3b811,stroke:#94a3b8,stroke-width:1px,stroke-dasharray:4 3

  class EMU source
  class CON,VAL ingest
  class RAW,LEDGER,VALID topic
  class DLQ,SINK dlq
  class FLINK,SPARK process
  class DB store
  class GRAF,PROM serve
  class REPLAY,RECON ops

  style OPS fill:#94a3b808,stroke:#94a3b8,stroke-width:1px,stroke-dasharray:4 3

  %% Edges are numbered in the order written above, from 0.
  %% Adding or reordering an edge shifts which lines are red.
  linkStyle 6,7,10,13,14 stroke:#ef4444,stroke-width:2px
```

## Success metrics

From Section 9 of the Project Plan, signed off by the partner on Oct 7. Targets are for
Dec 8 on the `soak-200` workload.

| | Metric | Target |
|---|---|---|
| **M1** | Nothing lost without a record | 0 unexplained events in a 30-min run, reconciled against the control record |
| **M2** | Bad data never reaches users | 100 % of injected invalid events in the DLQ, inspectable and replayable |
| **M3** | Fresh live view | p95 ≤ 5 s from event `ts` to visible, shown on the health view |
| **M4** | Failures handled | 2 of 2 agreed failures detected in ≤ 2 min, recovered with documented steps |
| **M5** | Reproducible hand-off | Fresh clone to running in ≤ 30 min, README only |

Two more criteria have no fixed number: an **engine comparison** (one slice on Flink and
Spark) and a **measured improvement** (one profiled bottleneck, one change, same test
before and after).

## Every component, and the requirement that forces it

The partner's rule: every component must satisfy a stated requirement. Being popular
or industry standard is not a sufficient reason to include it.

| Component | Requirement it satisfies | For |
|---|---|---|
| TCP Connector | Reads the stream without ever falling behind, because the emulator silently evicts slow readers | M1 |
| Kafka `raw-events` | Every raw line is durable before anything touches it, so a wrong rule can be fixed and replayed | M1, M2 |
| Kafka `ingest-ledger` | Records our own connects and disconnects, so a `seq` gap can be blamed on us or on the source | M1 |
| Validator | Checks fields, types and ranges against `schema.json` before anything downstream sees them | M2 |
| Kafka `valid-events` | A clean stream, so processing never has to defend against malformed input | M2 |
| Kafka `dlq-events` + DLQ Sink | Bad events are kept with a reason, counted and inspectable in SQL, never silently dropped | M2 |
| Flink | Event time, late flag within the 10 s bound, dedup, checkpointed state for recovery | M1, M3, M4 |
| Spark | Runs the same rule on the same input, for the comparison only | Engine comparison |
| TimescaleDB | Readings, latest state per device, DLQ rows and 1-min history in one database | M3, history |
| Grafana | The two views below, refreshed every 1 s | M3, M4 |
| Prometheus | The numbers behind the health view: ingest rate, consumer lag, p95 delay, DLQ depth | M3, M4 |
| DLQ Replay | Corrected events re-enter the pipeline, the "replayable" half of M2 | M2 |
| Reconciliation | Gives every expected `seq` exactly one outcome, using the control record, `raw-events`, the ledger and the DB | M1 |

## What the views show

Agreed with the partner on Oct 15. Grafana only, no custom front end, and no more than this.

- **Live view:** latest readings per device (heart rate, SpO2, temperature, steps,
  battery, activity), whether each device is active or silent, and data freshness
  against the 5 s budget.
- **Trust and health view:** events stored, events in the DLQ and why, events
  unaccounted for (must be 0), ingest rate, lag and end-to-end delay. A failure must
  show here within 2 minutes.
- **History:** one question. How does heart rate trend over a run, by activity and by
  device?

## Decisions

### Approved by the partner

| Decision | What we chose |
|---|---|
| Ingest boundary | Thin connector → `raw-events`, a separate validator, a watchdog that reconnects on silent eviction, and the ingest ledger |
| Correctness model | Event identity is `(source, run, device, seq)`. Idempotent upsert, a 10 s lateness bound (late events are flagged, not dropped), and every `seq` reconciled |
| Storage and freshness | TimescaleDB with a latest-state table, and Grafana at a 1 s refresh |
| Run boundary | `POST /profile` starts a run and resets every device to `seq` 1. Anything before it is warm-up |
| Source of truth | The emulator's `schema.json` defines fields and ranges, not the original plan |

### Proposed, to confirm at Gate 1

| Question | Proposal | Why |
|---|---|---|
| What is the Validator built in? | Python, in the shared `pulse-py` image, using `jsonschema` against `schema.json` | The contract is already JSON Schema, 143 ev/s is a light load, and it keeps Flink risk (R1) away from the DLQ |
| Who triggers a replay? | An operator, with `pulsectl dlq replay`. No automatic loop | The upsert on `(source, run, device, seq)` makes a repeated replay harmless, so there is nothing more to build |
| Which environment produces which number? | Every Section 9 number comes from the demo laptop: `soak-200`, full Compose stack, 30-min run. M5 is timed on a clean laptop by someone who did not write the setup. CI produces no numbers | One machine means one set of conditions, and the reported numbers match what the Expo shows |
| How small can the demo profile get? | The core pipeline only: no Spark, no `tools`. Size it with `make mem` once Flink and TimescaleDB are in Compose | Spark is not needed on Dec 8, and the profile must fit the smallest laptop on the team |

## Measured numbers

Every measured number, including the baseline and the stack footprint, lives in
[`docs/benchmarks.md`](../benchmarks.md#tests), so there is one copy.
