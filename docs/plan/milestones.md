# Milestones

The build milestones come from [requirements](../requirements.md#build-milestones).
Each one lists the seams that must be integrated by then. The tasks due by each
milestone are on the board: every task issue has a milestone, and the
[Next 7 days](https://github.com/users/tamirkifle/projects/1/views/7) view groups
the coming ones by milestone ([tasks](tasks.md)).

| Date | Milestone | Integrated by then |
|---|---|---|
| Fri Oct 16 | Gate 1 architecture review | — (decisions only) |
| Wed Oct 21 | Contracts v1 and the full Compose skeleton | Contract open questions answered; all core services start |
| **Fri Oct 23** | **Thin slice**, and the R1/R2 Plan B decision | Emulator → connector → `raw-events` → validator → `valid-events` → Flink → `telemetry` / `device_state` → Grafana live view |
| Thu Oct 29 | Course mid-term presentation | The same slice, shown live |
| **Fri Oct 30** | **Gate 2**: vertical slice with validation, history, setup and the live view | Plus the ingest sink, the ingest ledger, late/dedup, history, metrics, and a README that works from a fresh clone |
| **Fri Nov 13** | **Core acceptance checks** pass | Plus F1, F2, DLQ replay, reconciliation at 0 unexplained, the trust-and-health view, and M5 timed |
| Fri Nov 20 | Measure and stabilise | Plus the unified bench on the demo laptop, the engine comparison, and the measured improvement |
| Mon Nov 30 | Code freeze; backup demo video | — |
| Fri Dec 4 | Gate 3 dry run | — |
| Tue Dec 8 | Experience Expo | — |
| Thu Dec 10 | Hand-off: tagged release | — |

**If we fall behind**, cut in this order (MVP §7): stretch work, then comparison
depth, then improvement depth. The core pipeline, the DLQ and the two failures are
never cut.
