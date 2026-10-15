# Pulse Console UI Map

What every part of the operator console shows, and how to read it.

Start it with `make tools`, then open http://localhost:8080.

## 01 Top bar: the emulator's own status

| Element | What it shows |
|---|---|
| `● signal` | Green = the console is reading port 9000. Red = no data arriving. |
| `profile` | Which preset is loaded: `normal-10`, `normal-50`, `soak-200`, or a custom count. |
| `devices` | How many virtual watches are configured. |
| `emitted` | Total events the emulator has produced since it started. Cumulative, never resets. |
| `uptime` | Seconds since the emulator last restarted. |
| `in N ev/s` | Events per second actually reaching the console right now. |

## 02 Left panel: control

| Button | What it does |
|---|---|
| `start / stop` | Turns the data stream on or off. When stopped, the emulator closes port 9000 entirely, so a reader gets `Connection refused`, not silence. |
| `reset all failures` | Clears every injected anomaly. Always press this before a measured run: injected failures do not drain when a client disconnects, so a run otherwise inherits the previous run's anomalies. |
| `10 / 50 / 200` | Switch device count. **Warning:** this resets every device's `seq` back to 1, even if the preset is unchanged. |
| `custom + apply` | Any device count. Above 999, ids get longer (`pulse-dev-1000`); `schema.json` accepts them since Oct 15. |
| `dropout` | One device goes silent for the window. Its `seq` keeps counting while dark. |
| `corrupt` | Replaces N events with malformed lines or impossible values. |
| `late` | Holds N events back, then releases them out of order with their original `ts` and `seq`. |
| `schema` | Renames `heart_rate_bpm` to `hr_bpm` and `spo2_pct` to `spo2` for the window, then reverts. |
| `combined` | All four at once. |
| `clear counters` | Wipes the detector statistics and restarts the observation clock. Does not touch the emulator. |

## 03 Trust: the four numbers that matter

| Tile | Meaning | Recoverable? |
|---|---|---|
| `clean` | Events that passed every check. The data you can actually trust. | — |
| `never delivered` | Events that existed but never arrived, proven by a gap in `seq`. | No. Gone at the source. |
| `delivered, unusable` | Arrived, but wrong: impossible values, renamed fields, or too late to use. | Sometimes. Depends on class. |
| `fleet produced` | What the watches actually generated, derived from each device's `seq` span. | — |

The gap between **clean** and **fleet produced** is the whole project. For measured
numbers, see [Measured facts](../../../docs/runbook.md#measured-facts) in the runbook.

## 04 Devices: one square per watch

Each square shows two things:

| Part | Tells you | Time frame |
|---|---|---|
| Border colour | What the device is doing right now | Live state |
| Filled centre | Whether it has ever lost events this session | History, until counters are cleared |

| Border | State |
|---|---|
| Green | Live and sending. |
| Red | Dark. No data for more than 3 seconds. |
| Purple | Schema drift. Its field names have changed. |

A green square with a red centre means **healthy now, damaged earlier**. A device can
recover and look fine, but the hole in its history stays.

## 05 Live stream: events as they arrive, newest first

Each row shows the nine documented fields:
`time · device · seq · hr · spo2 · temp · batt · activity · steps`.

**Click any row** to expand the complete raw line exactly as it came off the wire. Known
field names are teal and unknown ones are purple. For example, this is a drifted line:

```json
{"device_id": "pulse-dev-096", "ts": "2026-10-13T22:27:51.164Z", "seq": 1,
 "hr_bpm": 138.6, "spo2": 99.1, "steps_cumulative": 3264, "skin_temp_c": 35.0,
 "battery_pct": 96.8, "activity": "run"}
```

It is valid JSON with a continuous `seq` and no error anywhere, but `heart_rate_bpm` and
`spo2_pct` are gone. A naive pipeline writes `NULL` into both and reports itself healthy.

## 06 Issues and failure classes: the seven ways data goes wrong

| Class | What it means | Recoverable? |
|---|---|---|
| `L1 PARSE_FAIL` | Malformed line. Truncated JSON or garbage text. | No. The payload is destroyed. |
| `L2 SEQ_GAP` | A jump in `seq`. Events existed and never reached us. | No. Gone at the source. |
| `L3 SILENT` | A device has sent nothing for over 3 seconds. | A state, not a loss. |
| `L4 POISON` | Valid JSON holding an impossible value, e.g. `heart_rate_bpm` 9999. | Row survives, value is wrong. |
| `L5 SCHEMA_DRIFT` | A required field renamed or missing. The quiet one. | Yes. Map the field and replay. |
| `L6 LATE_DROP` | Arrived after the watermark closed. Lost by our own config, not the source. | Yes. Widen the watermark. |
| `L7 DUP_SEQ` | The same `(device, seq)` seen twice. | Yes. Idempotent upsert. |

`loss-monitor` counts L4 as `L4_OUT_OF_RANGE`. It is the same class.

## 07 Ground truth: the answer key

The emulator's own control record lists every anomaly it injected, as it injected it.
Compare your detections against it to prove you caught everything.

| Scenario | Does the control record let you count affected events? |
|---|---|
| `corrupt` | Yes. One entry per event, naming `device_id` and `seq_replaced`. |
| `late` | Yes. One entry per event. |
| `dropout` | Yes, derived. `first_missing_seq` and `last_missing_seq` give the range. |
| `schema-change` | **No.** Only the window is logged. There is no per-event ground truth, so a percentage cannot be computed for this class. |

## 08 Reading a failure, and 09 rules before a measured run

Both live in [`docs/runbook.md`](../../../docs/runbook.md): see
[Rules for any measured run](../../../docs/runbook.md#rules-for-any-measured-run) and
[Three things that all look like "no data"](../../../docs/runbook.md#three-things-that-all-look-like-no-data).
