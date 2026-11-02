# Contract: Emulator source

**Version:** v1 · 2026-10-29 (open question settled, see [Decisions](#decisions-v1) and [L-contracts-v1](../decisions/log.md))
**Producer:** the partner's emulator (vendored, frozen until Dec 8) · **Consumer:** Ingestion
**Decided by:** [L-schema](../decisions/log.md), [L-emulator](../decisions/log.md), [ADR-0001](../decisions/adr/0001-ingest-boundary.md), [ADR-0002](../decisions/adr/0002-correctness-model.md)

This file records how we use the emulator's interface, and the rules we follow when
we do. The emulator's own [README](../../emulator/README.md) and
[`schema.json`](../../emulator/schema.json) are authoritative. Where they say
nothing, [emulator behaviour](../emulator-behaviour.md) records what we observed.

## Data port: TCP 9000

- **Framing.** Newline-delimited JSON (NDJSON), UTF-8, one event per line. In every
  test so far, corrupt lines also arrived as their own newline-terminated lines.
- **A normal event** has exactly the nine fields in `schema.json`. Additional
  properties are not allowed.
- **Every client receives the full stream.** The stream cannot be split across
  readers.
- **Rule: only the connector connects.** Anything else reads Kafka. The console
  (`make tools`) is a second reader, so it never runs during a measured run.
- **Rule: never block the reader.** The emulator silently evicts a reader that falls
  behind ([silent eviction](../emulator-behaviour.md#silent-eviction)).

Example of a normal line:

```json
{"device_id": "pulse-dev-003", "ts": "2026-10-13T00:57:06.363Z", "seq": 3, "heart_rate_bpm": 130.9, "spo2_pct": 96.6, "steps_cumulative": 14117, "skin_temp_c": 35.9, "battery_pct": 60.3, "activity": "run"}
```

## Control API: HTTP 9001

| Endpoint | We use it for | Our rule |
|---|---|---|
| `GET /status` | The watchdog: `connected_clients`, `running`, `events_emitted`, `late_buffered`, `silenced_devices` | Poll once per second. Do not trust `active_failures`, because it never clears for `late` and `corrupt`. |
| `POST /profile` | Starting a run (`{"preset": "soak-200"}`) | Through `pulsectl run start`, which prints the new `run_id`. It resets every device to seq 1, and the connector finds the new run from that ([raw-events](raw-events.md#runs)). Never call it mid-run. |
| `POST /reset` | Clearing injected failures before a measured run | Run it before every measured run ([runbook](../runbook.md)) |
| `POST /inject` | Failure scenarios (`dropout`, `corrupt`, `late`, `schema-change`, `combined`) | Only from test scripts. Each call returns an `anomaly_id`. |
| `GET /control-record?limit=N` | The ground truth for reconciliation | Classify by event content and match by (device, seq). Window times are approximate. |
| `POST /start`, `POST /stop` | Not used | — |

## Control record

- **What it holds.** One JSON object per line. `kind` is one of `lifecycle`,
  `control` or `anomaly`.
- **Dropouts.** An anomaly entry for a dropout carries `first_missing_seq` and
  `last_missing_seq`. These are exact; use them, never window × rate.
- **Corrupt events.** An entry for a corrupt event carries `seq_replaced`.
- **Anomalies we never received.** The control record also logs anomalies that were
  injected while nobody was connected. Reconciliation records these as
  `coverage = not_seen` in the [`control_record` table](database.md#control_record).

## Decisions (v1)

The v0 open question, settled on 2026-10-29 ([L-contracts-v1](../decisions/log.md)):

- **The F1 inject parameters** are `corrupt` with `{"count": 50, "mode": "mixed"}`, plus
  `schema-change` with its defaults (`window_s` 15), as in the
  [test plan](../test-plan.md#failure-scenarios) (F1, T1.5, T2.8).

## Changing this contract

The emulator is frozen. If the partner announces a change, follow the
[change process](README.md#change-process) and update
[emulator behaviour](../emulator-behaviour.md).
