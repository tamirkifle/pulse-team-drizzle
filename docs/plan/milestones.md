# Milestones

The build milestones come from [requirements](../requirements.md#build-milestones).
Each one lists the seams that must be integrated by then, and the tasks that deliver
them ([tasks](tasks.md)).

| Date | Milestone | Integrated by then | Tasks |
|---|---|---|---|
| Fri Oct 16 | Gate 1 architecture review | — (decisions only) | X-01 |
| Wed Oct 21 | Contracts v1 and the full Compose skeleton | Contract open questions answered; all core services start | X-02, REL-01, REL-02 |
| **Fri Oct 23** | **Thin slice**, and the R1/R2 Plan B decision | Emulator → connector → `raw-events` → validator → `valid-events` → Flink → `telemetry` / `device_state` → Grafana live view | ING-02, ING-04, ING-08, PRC-01, PRC-02, STO-01, STO-02, STO-03, X-03 |
| Thu Oct 29 | Course mid-term presentation | The same slice, shown live | — |
| **Fri Oct 30** | **Gate 2**: vertical slice with validation, history, setup and the live view | Plus the DLQ sink, the ingest ledger, late/dedup, history, metrics, and a README that works from a fresh clone | ING-03, ING-05, ING-07, PRC-03, PRC-07, STO-04, STO-07, REL-03, X-04 |
| **Fri Nov 13** | **Core acceptance checks** pass | Plus F1, F2, DLQ replay, reconciliation at 0 unexplained, the trust-and-health view, and M5 timed | ING-06, PRC-04, PRC-05, STO-05, REL-04, X-05 |
| Fri Nov 20 | Measure and stabilise | Plus the unified bench on the demo laptop, the engine comparison, and the measured improvement | PRC-06, STO-06, REL-05, REL-06, REL-07, X-06 |
| Mon Nov 30 | Code freeze; backup demo video | — | REL-08 |
| Fri Dec 4 | Gate 3 dry run | — | REL-08, X-07 |
| Tue Dec 8 | Experience Expo | — | X-07 |
| Thu Dec 10 | Hand-off: tagged release | — | REL-08 |

**If we fall behind**, cut in this order (MVP §7): stretch work, then comparison
depth, then improvement depth. The core pipeline, the DLQ and the two failures are
never cut.
