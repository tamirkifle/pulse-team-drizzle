# Stretch goals

These are **not committed**. The commitment is in [requirements](requirements.md).
This file holds the ambition, and the rules that stop it from hurting the core.

## The gate

A stretch item may start only when all of these are true:

1. The core acceptance checks passed (target **Fri Nov 13**). That means:
   - two failures demonstrated
   - DLQ replay works
   - a reconciled 30-minute `soak-200` run with 0 unaccounted events
   - p95 delay ≤ 5 s
   - a working start from a fresh clone
2. The Project Manager and the Technical Lead agree at sprint planning, and the
   Client Liaison tells the partner at the next Friday review.
3. No open risk with severity ≥ 15 affects the core ([risk register](risk-register.md)).

**Window:** Nov 16 – Nov 29.

**Kill rule:** at code freeze (**Mon Nov 30**), every unfinished item stops and is
recorded as future work. Nothing unfinished goes into the Dec 8 demo path. A stretch
item never takes an owner away from a failing core check.

## The partner's stretch items (MVP §3)

| # | Stretch goal | Done when (measurable) |
|---|---|---|
| S1 | **Automatic handling of compatible schema changes.** Known renames (such as `heart_rate_bpm` to `hr_bpm`) are mapped in the stream. Unknown changes still go to the DLQ. | During a `schema-change` window, 100 % of renamed-field events are processed within the normal delay target and none go to the DLQ; an unknown rename still lands in the DLQ |
| S2 | **AI-assisted root-cause analysis.** A tool sends recent DLQ samples, error logs and health metrics to an LLM, which returns a ranked root-cause guess with its evidence. This builds on Garima Daryani's DLQ triage idea and could extend to alert-driven remediation. | On 10 injected scenarios, the top-1 cause matches the control record in at least 8 of 10, and every answer cites its evidence |

## Other candidates

| # | Stretch goal | Done when (measurable) |
|---|---|---|
| S3 | **Connector fail-over with zero loss.** Two connectors read the same stream (two clients receive byte-identical lines, [T06](benchmarks.md#tests)), and one can stop without loss. | Stop one connector during a 30-minute `soak-200` run: 0 unaccounted events |
| S4 | **Replicated event log.** Three Kafka brokers with replicated topics. | Stop one broker during a 30-minute run: 0 unaccounted events, recovery without manual steps |
| S6 | **24-hour soak** at `soak-200`, with periodic controlled failures | 0 unaccounted events over 24 h, and memory use stays flat |
| S7 | **Cloud portability.** The same Compose stack on one cloud instance. | A fresh start in the cloud from the README in ≤ 30 min, within budget |

S5 (multi-emulator scale-out on the Explorer cluster) is not in the project plan, so
it is not listed.
