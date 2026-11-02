# 2026-10-20 · Gate 1 sign-off (weekly standup)

**Who:** Rahul Suryodai (partner) and the whole team: Tamir Yirga (Client Liaison),
Chih-Liang Wang, Garima Daryani, Yiting Chen, Richa Padhariya, Aryan Singh
**Channel:** Zoom, 4:30 PM, the weekly standup (moved from Friday to Tuesday).
The written Gate 1 review was sent on Oct 19, before the call. It listed what changed
since the [Oct 15 approval](2026-10-15-partner-reply.md), and one item for sign-off.

## Decisions

| decision | recorded in |
|---|---|
| DLQ replay is operator-triggered. The original raw line goes back to `raw-events` and is validated again. A renamed field is handled by a validator alias map that applies to replayed events only; the emulator's `schema.json` is never edited. | [ADR-0009](../decisions/adr/0009-dlq-replay-path.md) |
| Gate 1 is signed off. Everything approved on Oct 15 stands unchanged. | [Oct 15](2026-10-15-partner-reply.md) |

## Shown as team decisions

These were in the review as the team's own choices, not for sign-off. Rahul raised no
objection. They stay team decisions (`Draft` in the [decision log](../decisions/log.md)),
and he is welcome to suggest changes.

| item | recorded in |
|---|---|
| The data topics are keyed by `device_id`, not by `source_id` as in the draft diagram, so each device's events stay in order and the load spreads over 3 partitions | [L-keys](../decisions/log.md) |
| Every reported number comes from one machine, the demo laptop | [L-measure-env](../decisions/log.md) |
| On Dec 8 the demo runs the core pipeline only; Spark runs only for the comparison measurements | [L-demo-profile](../decisions/log.md) |
| An event is flagged late only past the 10 s bound, so the emulator's default 4–8 s late events are stored with no flag. The demo injects late events of 15 s or more to show the flag. | [ADR-0002](../decisions/adr/0002-correctness-model.md) |
| The settings inside ADR-0004 to ADR-0008 (language, topic keys, partitions, retention, memory limits) are implementation details the team chooses | [architecture](../architecture/README.md) |

## Also

- Rahul asked for one shared Google Drive folder with what we send him and the
  project information. It was shared on Oct 22.

## Open after this meeting

- None for Gate 1.
