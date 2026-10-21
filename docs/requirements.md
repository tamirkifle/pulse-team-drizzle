# Requirements

This file lists the requirements that shape the pipeline: what it must do, how fast,
how correct, and within which limits. It is extracted from the team's project plan
(v1.0, Oct 8), which the partner signed off on Oct 7. Where a later partner decision
changed something, the item says so. Housekeeping such as roles, stakeholders,
communication and the business case stays in the full plan, which the Client Liaison
holds.

Each item ends with its source: `(MVP §n)` is a section of the project plan, and
`(partner YYYY-MM-DD)` is a decision recorded in [meetings](meetings/).

## Goal

By **Tue Dec 8, 2026** (the Experience Expo), deliver one reproducible pipeline,
packaged with Docker. It must:

- read the partner's emulator at the `soak-200` profile (200 virtual devices)
- show a focused live view
- answer one historical question
- send 100 % of injected invalid events to a dead-letter queue (DLQ) where they can be inspected and replayed
- keep the p95 end-to-end delay at or below 5 s
- account for every event in a 30-minute run, checked against the emulator's control record
- recover from two agreed failure scenarios using documented steps

Hand-off is **Thu Dec 10, 2026**. (MVP §2)

## Metrics

| id | metric | target (Dec 8, `soak-200`) | how measured | signed-off baseline |
|---|---|---|---|---|
| M1 | Unexplained events | 0 in a 30-min run. Gaps at the source are detected and labelled. | Reconcile every event against the control record. Each one is stored, in the DLQ, flagged late or duplicate, or a labelled source-side gap. | ≈750 events lost silently in one 5-s reconnect |
| M2 | Invalid events isolated | 100 % of injected invalid events in the DLQ, inspectable and replayable | Compare the DLQ contents with the anomalies listed in the control record | 0 % checked; 100 % of events during a 15-s schema change unusable |
| M3 | End-to-end delay, p95 | ≤ 5 s, shown on the health view | From the event timestamp (`ts`) to visible in the live view, over a 30-min run | 31 s behind, with no warning |
| M4 | Agreed failures handled | 2 of 2 detected on the health view in ≤ 2 min, then recovered with documented steps | Run each scenario 3 times and time detection and recovery | 0 of 2 (no detection) |
| M5 | Setup from a fresh clone | ≤ 30 min using the README only | A member who did not write the setup, on a clean laptop | not possible (no environment) |
| M6 | Engine comparison | One narrow slice, the same input, delay and throughput on both engines, and a written conclusion | See [test plan](test-plan.md#engine-comparison) | — |
| M7 | Measured improvement | One profiled bottleneck, one targeted change, the same test before and after | See [test plan](test-plan.md#profiling-method) | — |

All seven were signed off on Oct 7. M6 and M7 have no fixed number, because their
result is the finding itself. (MVP §9)

The baselines come from the Oct 5 tests of a program that reads the stream directly,
with no platform behind it. See [benchmarks](benchmarks.md#tests) rows T01–T04 for
their environment (T04 was measured on Oct 6).

## Functional requirements

- **FR1** A connector for the emulator's TCP stream that handles reconnect, buffering,
  back-pressure, retries and ordering. (MVP §3)
- **FR2** Validate required fields, types, units, versions and event identity. (MVP §3)
- **FR3** Invalid events go to a DLQ, where they are counted and can be inspected,
  corrected and replayed. Nothing is dropped silently. (MVP §3)
- **FR4** Account for every event against the control record: stored, in the DLQ,
  flagged late or duplicate, or a labelled source-side gap. (MVP §9)
- **FR5** A live view of selected signals, device status, data quality and platform
  health. (MVP §3)
- **FR6** One current-state question and one historical question. The scope is fixed:
  two Grafana views and one history question, as in
  [L-dashboard](decisions/log.md). (MVP §3; partner 2026-10-15)
- **FR7** Two controlled failures, each with detection, impact and recovery steps. The
  scenarios are in [L-failures](decisions/log.md). (MVP §3; partner 2026-10-15)
- **FR8** A narrow comparison of two engines (Flink and Spark) on one slice with the
  same input. (MVP §3)
- **FR9** One profiled bottleneck, one targeted change, and a before/after
  measurement. (MVP §3)

## Non-functional requirements

- **NFR1** p95 end-to-end delay ≤ 5 s, from event `ts` to visible in the live view,
  over a 30-min run. (MVP §9)
- **NFR2** 0 unexplained events in a 30-min run. (MVP §9)
- **NFR3** 100 % of injected invalid events in the DLQ. (MVP §9)
- **NFR4** Failures are detected on the health view in ≤ 2 min and recovered with
  documented steps. (MVP §9)
- **NFR5** Setup from a fresh clone takes ≤ 30 min with the README only. (MVP §9)
- **NFR6** The workload is `soak-200`, planned at ≈143 ev/s; see
  [L-rate](decisions/log.md). (MVP §4; partner 2026-10-07, 2026-10-12)

## Scope

**In scope** (MVP §3):

- A running solution: one pipeline from the emulator to a live view and a historical
  access path, started without undocumented steps.
- Ingestion: a connector; validation of required fields, types, units, versions and
  event identity; buffering, so a slow or restarting part loses no events.
- Basic data quality: a DLQ where events are counted and can be replayed, reconciled
  against the control record.
- A user-facing view: the live view and the history question (see FR6).
- Reliability evidence: two controlled failures, each with detection, impact and
  recovery steps.
- Measurement: one defined workload; a time-boxed comparison of two engines on one
  slice; one profiled bottleneck with a before/after measurement.
- An engineering record: decision records, a diagram, a setup and operating guide, the
  data contract, and the test procedure.

**Out of scope** (MVP §3):

- Changing, patching or reading the emulator's internal code (the black-box rule).
- A second full pipeline. The second engine runs only the comparison slice.
- Predictive analytics, machine learning, medical or health diagnosis, and real
  people, devices or records. All data is synthetic.
- Richer dashboards, a custom web or mobile front end, production security hardening,
  and 24/7 operation.
- Stretch work before the core acceptance checks pass on Nov 13. See
  [stretch goals](stretch-goals.md).
- Accelerometer, gyroscope and GPS signals. The emulator does not send them, and
  `schema.json` is the field contract. (partner 2026-10-12)

## Environment

- Team laptops with Docker. The demo laptop has 16 GB of RAM. Open-source tools only,
  and $0 cloud cost. (MVP §4; partner 2026-10-07)
- Synthetic data only, so no privacy or medical review is needed. (MVP §4)
- The emulator's interface (TCP data port, HTTP control API, schema, control record)
  is frozen until Dec 8; see [L-emulator](decisions/log.md). (MVP §4; partner
  2026-10-15)
- The Northeastern Explorer cluster is an optional resource for measurement runs. The
  core does not depend on it. (MVP §3)
- Each pod depends on the interface of the pod before it. Interfaces are written down
  and tested together; see [contracts](contracts/README.md). (MVP §4)

## Build milestones

| Date | Milestone |
|---|---|
| Fri Oct 16 | Gate 1: architecture review |
| Fri Oct 23 | Thin slice: first events go from the emulator to the live view. This is the R1/R2 Plan B decision date. |
| Fri Oct 30 | Gate 2: a working vertical slice with validation, history, setup and the live view |
| Fri Nov 13 | Two failures demonstrated, DLQ replay works, core acceptance checks pass. Stretch gate. |
| Fri Nov 20 | Measure and stabilise: workload baseline, bottleneck, engine comparison, before/after result |
| Mon Nov 30 | Code freeze; backup demo video recorded |
| Fri Dec 4 | Gate 3: dry run |
| Tue Dec 8 | Experience Expo: live demo |
| Thu Dec 10 | Hand-off: tagged release |

(MVP §7)
