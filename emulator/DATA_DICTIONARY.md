# Pulse Telemetry — Data Dictionary

Every line on the TCP data port (default 9000) is one JSON object per line
(newline-delimited JSON), except during `corrupt` scenarios. Field reference
for **normal** events (see `schema.json` for the machine-readable schema).

| Field | Type | Units | Normal range | Notes |
|---|---|---|---|---|
| `device_id` | string | — | `pulse-dev-001` … `pulse-dev-N` | Stable per virtual wearable; N = profile device count. |
| `ts` | string | UTC | ISO-8601, e.g. `2026-10-01T12:00:01.123Z` | Millisecond precision, `Z` suffix. Event generation time. |
| `seq` | integer | — | ≥ 1, +1 per event | Per-device sequence. **Keeps counting even when a device is in dropout**, so a dropout shows up as a gap in `seq` as well as in time. |
| `heart_rate_bpm` | number | beats/min | rest 55–90, walk 90–125, run 120–165 | Random-walk drift around the activity band; occasional natural drift outside the band is possible but values stay within 45–175. |
| `spo2_pct` | number | % | 94.5–100 | Slow random walk; healthy range. |
| `steps_cumulative` | integer | steps | ≥ 0, non-decreasing | Rises with activity: ~0/s at rest, ~1–3/s walking, ~2–4/s running. |
| `skin_temp_c` | number | °C | 33.0–37.5 | Drifts toward ~35.2 at rest/walk, ~36.2 when running. |
| `battery_pct` | number | % | 5–100 | Starts 45–100, drains very slowly. |
| `activity` | string | — | `rest` / `walk` / `run` | Changes occasionally (~2% chance per emitted event). |

## Anomalous deviations (failure scenarios)

These intentionally break the contract above; each is also logged in
`control-record.jsonl` with full details (the ground truth):

- **dropout** — a device emits nothing for a window (default 10 s). Detect via
  time gaps and `seq` jumps. The `seq` counter keeps running while silent.
- **corrupt** — a line is not valid JSON (truncated/garbage), or valid JSON
  with a physiologically impossible value (`heart_rate_bpm`, `spo2_pct`, or
  `battery_pct` set to e.g. 9999, −50, 1e9).
- **late** — events are held back (default 5 s) and arrive out of order. They
  keep their original `ts` and `seq`, so ordering by arrival ≠ ordering by
  event time.
- **schema-change** — for a window (default 15 s), `heart_rate_bpm` is renamed
  to `hr_bpm` and `spo2_pct` to `spo2`; the old names disappear. Reverts
  automatically; the revert is also logged.
- **combined** — dropout + corrupt + late + schema-change running together.
