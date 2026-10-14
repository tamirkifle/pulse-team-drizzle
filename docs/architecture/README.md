# Pulse Platform Architecture

Design artifacts for the Pulse / Team Drizzle data platform.
Owner: Aryan Singh (Reliability / DevOps)

## Contents

| File | What it is |
|---|---|
| `architecture.html` | System design panel: reviewed architecture diagram, the three additions, the component-to-requirement table, and the open Gate 1 questions. Open in a browser. |

Published: https://claude.ai/artifact/CNECDquwYx5koJ9pqts2B9

## Review summary

The draft design is sound. Three edges were missing, and each is required by a
success metric already committed to in Section 9 of the Project Plan:

| Addition | Why | Metric |
|---|---|---|
| Replay path out of the DLQ | "inspectable **and replayable**" | Metric 2 |
| Prometheus metrics layer | p95 and detection time are "shown on the health view" | Metrics 3, 4 |
| Control-record reconciliation | "reconcile every received event against the control record" | Metric 1 |
| Late-event side output from Flink | 18 events (1.9%) were dropped by our own watermark on Oct 5 | Metric 1 |

## Kept from the draft

- `raw-events` topic before validation, so raw data is durable before anything touches it
- DLQ in both Kafka (replay) and SQL (inspection)
- Validation outside Flink, which contains R1 risk and keeps the DLQ independent of Flink

## Open for Gate 1 (Oct 16)

1. What is the Validator implemented in?
2. Who triggers a replay, and how is double-counting prevented?
3. Which environment produces which Section 9 number?
4. How small can the `demo` profile get?

## Measured baseline (Oct 5, 2026)

```
soak-200 throughput : 144 ev/s in Docker, 159 ev/s native (source-limited)
emulator footprint  : 17 MB RAM, ~2.6% CPU at 200 devices
untrustworthy data  : 29.7% of stream, of which 25.6% is silent schema drift
reconciliation      : 50 missing events = 27 dropout + 5 malformed + 18 late (exact)
```
