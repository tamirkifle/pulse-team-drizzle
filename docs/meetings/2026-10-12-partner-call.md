# 2026-10-12 · Partner call

**Who:** Rahul Suryodai (partner), Tamir Yirga (Client Liaison)
**Channel:** video call. A written brief with the draft architecture and the Gate 1 drafts was sent afterwards.

## Decisions

| decision | recorded in |
|---|---|
| The draft architecture and its diagram look right. Rahul asked us to keep it simple: the plan felt too strict, so don't over-invest. | [architecture](../architecture/README.md) |
| Workload baseline: `soak-200` at the measured ≈143 ev/s | [L-rate](../decisions/log.md) |
| A run starts with `POST /profile`. Events before it are warm-up. | [ADR-0002](../decisions/adr/0002-correctness-model.md) |
| Renamed fields: DLQ, then update validation, then replay. Keep it simple; no special reprocessing. | [ADR-0009](../decisions/adr/0009-dlq-replay-path.md) |
| The 10 s lateness bound is approved | [ADR-0002](../decisions/adr/0002-correctness-model.md) |
| The emulator's `schema.json` is the field contract, not the original plan | [L-schema](../decisions/log.md) |
| Accelerometer, gyroscope and GPS are out of scope | [L-sensors](../decisions/log.md) |
| CI: a private GitHub repo with the emulator and GitHub Actions. Rahul gets access. | [L-ci](../decisions/log.md) |
| The ingest boundary and the correctness model (presented as drafts) | [ADR-0001](../decisions/adr/0001-ingest-boundary.md), [ADR-0002](../decisions/adr/0002-correctness-model.md) |

## Open after this meeting

- Rahul to send his expectations for user-level metrics and the dashboard. The historical view waits on this.
- Rahul's GitHub username, for repo access.
- Rahul may change the emulator (for example, starting only after a profile begins).
