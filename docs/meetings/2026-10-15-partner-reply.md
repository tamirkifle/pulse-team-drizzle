# 2026-10-15 · Partner reply to the Oct 12 brief

**Who:** Rahul Suryodai (partner), Tamir Yirga (Client Liaison)
**Channel:** email, two messages. The second message carried the corrected `schema.json`.

## Decisions

| decision | recorded in |
|---|---|
| The dashboard is two Grafana views (live, and trust-and-health) plus one history question. No custom front end and no expansion. | [L-dashboard](../decisions/log.md) |
| Gate 1 drafts approved unchanged: the two failure scenarios | [L-failures](../decisions/log.md) |
| Gate 1 drafts approved unchanged: the three decision records (ingest boundary, correctness model, storage and freshness) | [ADR-0001](../decisions/adr/0001-ingest-boundary.md), [ADR-0002](../decisions/adr/0002-correctness-model.md), [ADR-0003](../decisions/adr/0003-storage-and-freshness.md) |
| Gate 1 drafts approved unchanged: the comparison slice and the profiling method | [L-comparison](../decisions/log.md), [L-profiling](../decisions/log.md) |
| Gate 1 drafts approved unchanged: the deployment view (Kafka in KRaft mode, Flink with Spark for the comparison only, TimescaleDB, Grafana and Prometheus on one Compose network). Only the components were approved, not the parameters inside the ADRs. | [ADR-0005](../decisions/adr/0005-event-log.md), [ADR-0006](../decisions/adr/0006-stream-processing-stack.md), [ADR-0007](../decisions/adr/0007-observability.md), [ADR-0008](../decisions/adr/0008-deployment.md) |
| The emulator is frozen until Dec 8 | [L-emulator](../decisions/log.md) |
| `POST /profile` is the run boundary, so no emulator change is needed | [ADR-0002](../decisions/adr/0002-correctness-model.md) |
| Our silent-eviction and control-record timing observations are accurate. The watchdog and content-based classification are the right responses. | [ADR-0001](../decisions/adr/0001-ingest-boundary.md), [emulator behaviour](../emulator-behaviour.md#control-record-timing) |
| Corrected `schema.json`: `device_id` accepts 3 or more digits, so ids past 999 are valid. This is a documentation fix; the stream is unchanged. | [L-ids](../decisions/log.md) |

## Open after this meeting

- Rahul's GitHub username, for repo access.
