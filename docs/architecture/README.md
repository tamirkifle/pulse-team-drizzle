# Pulse Architecture

How Pulse moves wearable telemetry from the emulator to a live view, and why each part
is there. Owner: the Reliability/DevOps pod.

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
  SINK["<b>Ingest Sink</b><br/>dlq-events + ingest-ledger → tables"]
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
  LEDGER --> SINK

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
| Kafka `dlq-events` | Bad events are kept with a reason and counted, never silently dropped | M2 |
| Ingest Sink | Copies `dlq-events` and `ingest-ledger` into TimescaleDB, so bad events and our own outages can be inspected in SQL | M1, M2 |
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

Architecture decisions are in [`docs/decisions/adr/`](../decisions/adr/), one file each:

| ADR | Decision | Status |
|---|---|---|
| [0001](../decisions/adr/0001-ingest-boundary.md) | Ingest boundary: thin connector, durable `raw-events`, watchdog, ingest ledger | Accepted |
| [0002](../decisions/adr/0002-correctness-model.md) | Correctness model: identity `(source_id, run_id, device_id, seq)`, run = `POST /profile`, upsert, 10 s lateness bound, one outcome per seq | Accepted |
| [0003](../decisions/adr/0003-storage-and-freshness.md) | Storage and freshness: TimescaleDB, `device_state`, Grafana at 1 s | Accepted |
| [0004](../decisions/adr/0004-ingestion-stack.md) | Ingestion stack: Python connector, validator in Python with `jsonschema` | Draft |
| [0005](../decisions/adr/0005-event-log.md) | Event log: Kafka (KRaft), one broker, four topics | Accepted |
| [0006](../decisions/adr/0006-stream-processing-stack.md) | Stream processing: Flink primary, Spark for the comparison only, Plan B on Oct 23 | Accepted |
| [0007](../decisions/adr/0007-observability.md) | Observability: Prometheus for pipeline health, separate from business data | Accepted |
| [0008](../decisions/adr/0008-deployment.md) | Deployment: Docker Compose, one host, profiles | Accepted |
| [0009](../decisions/adr/0009-dlq-replay-path.md) | DLQ replay: operator-triggered re-publish to `raw-events` | Accepted |

Smaller decisions are rows in the [decision log](../decisions/log.md):

- the schema contract
- ids above 999
- dashboard scope
- failure scenarios
- topic keys (L-keys, Draft)
- the measurement environment (Draft)
- the demo profile (Draft)

Topic keys: the diagram above shows the topics, and their keys follow L-keys in the
decision log (Draft). The data topics are keyed by `device_id`. Message shapes are
in the [contracts](../contracts/README.md), and the Compose services are in
[deployment](deployment.md).

## Measured numbers

Every measured number, including the baseline and the stack footprint, lives in
[`docs/benchmarks.md`](../benchmarks.md#tests), so there is one copy.
