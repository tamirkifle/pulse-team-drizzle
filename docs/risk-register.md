# Risk register

These are the technical and delivery risks that affect the pipeline. Severity is
Likelihood (1–5) × Impact (1–5). Every risk has a Plan B and a trigger. The base
register is in the project plan (MVP §10).

| id | risk | L | I | severity | plan B | trigger | owner pod |
|---|---|---|---|---|---|---|---|
| R1 | The team is new to Flink, so the thin slice is late and Gate 2 shows no working flow | 4 | 5 | 20 | Spark Structured Streaming runs the core; Flink keeps only the comparison slice ([ADR-0006](decisions/adr/0006-stream-processing-stack.md)) | Fri Oct 23: no event from the emulator through Flink to the live view | Processing |
| R2 | The pods build parts that do not fit, so integration is left late and the end-to-end flow breaks | 4 | 5 | 20 | Stop new features; the whole team works on integration until the flow works. Prevention: [contracts](contracts/README.md) at every seam. | Fri Oct 23: the thin slice is not end to end, or it is broken at any later Friday review | All |
| R3 | Scope creep: stretch work or a deep engine comparison takes time from the core | 4 | 4 | 16 | Stop all stretch work; narrow the comparison and the improvement first | A stretch task starts before Nov 13, or a core check fails after Nov 13 | All |
| R4 | The live demo fails on Expo day (laptop, Docker, network or power) | 3 | 5 | 15 | A second laptop with the same setup, plus a recorded demo video | Any failure at the Dec 4 dry run, or the stack not live 30 min before the Dec 8 session | Reliability/DevOps |
| R5 | One laptop does not have enough memory or CPU for the full stack | 3 | 4 | 12 | Run the comparison engine separately; smaller memory settings; Explorer for measurement runs | The stack fails to start, or p95 > 5 s, on a 16 GB laptop by Oct 30 | Reliability/DevOps |
| R7 | The engine comparison or the performance work takes longer than planned | 3 | 4 | 12 | Narrow the comparison to one metric; report the improvement we measured, even if small | Comparison not finished by Fri Nov 20 | Processing |
| R8 | The emulator differs from its documents, or changes during the term | 1 | 3 | 3 | Treat the documents and our measurements as the contract; update [emulator behaviour](emulator-behaviour.md). Re-scored: the emulator is frozen until Dec 8 ([L-emulator](decisions/log.md)). | A test finds a field or behaviour the documents do not describe | Ingestion |
| R9 | No replay at the source: events sent while our connector is disconnected are lost | 3 | 3 | 9 | Detect the gap from seq numbers and the ingest ledger; report it as connection gap (O5), separate from pipeline loss | Reconciliation shows a gap during a connector restart | Ingestion |
| R10 | AI-assisted code or text has errors that nobody checks | 3 | 3 | 9 | Revert the change; re-review all work from the same AI session | A defect traced to an AI-assisted change with no verification entry in [AI_USE.md](../AI_USE.md) | All |
| R11 | The architecture review rejects a stack choice, or the partner changes scope after Gate 1 | 2 | 4 | 8 | Record the change in an ADR or decision-log row; if time runs short, cut in the agreed order (stretch, comparison depth, improvement depth) | Gate 1 (Oct 16) rejects a choice, or a scope change arrives after Oct 16 | Tech Lead |
| R12 | De-duplication drops valid events, for example after a seq reset at a new run | 3 | 5 | 15 | Identity includes `run_id` ([ADR-0002](decisions/adr/0002-correctness-model.md)); restart and profile-change tests (T2.3, T2.4); report any loss as an ingest outage | Reconciliation shows any unexplained missing event | Processing |
| R13 | The latency target is missed because sinks batch or wait for checkpoints | 3 | 4 | 12 | Time-based sink flush and idempotent upserts ([ADR-0003](decisions/adr/0003-storage-and-freshness.md)); tune the batch size; if still missed, agree a revised target with the partner in an ADR | The Gate 2 baseline p95 > 5 s | Storage & Serving |

Re-scored on 2026-10-15 by the Technical Lead. Reviewed at each sprint planning.

R6 from the project plan is about team capacity, not the pipeline, so it is tracked
outside this file.
