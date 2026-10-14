# Pulse — Synthetic Wearable Telemetry Emulator

`emulator.py` is a **black-box data source** for the Team Drizzle project. It
simulates virtual wearable devices streaming telemetry as newline-delimited
JSON over TCP, with a separate HTTP control API for profiles, stream control,
and failure injection. Every injected anomaly is also written to
`control-record.jsonl` — the ground truth you can verify your detection
against.

## Black-box boundary

- Interact **only** through the documented TCP data port and HTTP control API.
- Do **not** modify, patch, or read `emulator.py` internals to gain an
  advantage — the graded work is your platform's ingestion, detection, and
  recovery logic, not the emulator's.
- You **may** read this README, `DATA_DICTIONARY.md`, `schema.json`, and
  `sample-payloads/` — those are the contract.

## Quickstart

```bash
# Build and run (data: 9000/tcp, control: 9001/tcp)
docker build -t pulse-emulator .
docker run -p 9000:9000 -p 9001:9001 pulse-emulator

# Soak profile, deterministic anomalies, custom seed:
docker run -p 9000:9000 -p 9001:9001 pulse-emulator \
  python emulator.py --profile soak-200 --seed 7 --scenario dropout

# Without Docker (Python 3.10+, stdlib only — no pip install needed):
python3 emulator.py --profile normal-10 --seed 42
```

The stream starts automatically on launch.

## Connecting to the data port (TCP 9000)

Each line is one JSON telemetry event (see `schema.json` / `DATA_DICTIONARY.md`).
Multiple clients can connect; every client receives the full stream.

```bash
# Peek at the raw stream (first 3 lines)
python3 -c "
import socket
s = socket.create_connection(('localhost', 9000))
f = s.makefile()
for _ in range(3): print(f.readline().strip())
"
```

For Kafka/Spark/Flink ingestion, point your source connector at
`localhost:9000` as a TCP socket source.

## Control API (HTTP 9001)

All endpoints speak JSON. Base URL: `http://localhost:9001`.

### `GET /status` — stream state

```bash
curl -s localhost:9001/status | python3 -m json.tool
```

```json
{
  "running": true,
  "profile": "normal-10",
  "device_count": 10,
  "events_per_sec_per_device": 1.0,
  "events_emitted": 12340,
  "uptime_s": 1234.5,
  "connected_clients": 1,
  "active_failures": ["dropout pulse-dev-003 for 10s"],
  "silenced_devices": ["pulse-dev-003"],
  "late_buffered": 0,
  "seed": 42
}
```

### `POST /profile` — set device count / rate

```bash
# Preset:
curl -s -X POST localhost:9001/profile \
  -H 'Content-Type: application/json' -d '{"preset": "normal-50"}'

# Custom:
curl -s -X POST localhost:9001/profile \
  -H 'Content-Type: application/json' \
  -d '{"device_count": 25, "events_per_sec_per_device": 2.0}'
```

Applying a profile re-creates the device fleet (sequence numbers restart).

### `POST /start` and `POST /stop` — stream control

```bash
curl -s -X POST localhost:9001/stop
curl -s -X POST localhost:9001/start
```

### `POST /inject` — failure scenarios

```bash
# Device goes silent for 10 s (default)
curl -s -X POST localhost:9001/inject \
  -H 'Content-Type: application/json' -d '{"scenario": "dropout"}'

# Dropout a specific device for 30 s
curl -s -X POST localhost:9001/inject \
  -H 'Content-Type: application/json' \
  -d '{"scenario": "dropout", "params": {"device_id": "pulse-dev-003", "window_s": 30}}'

# 5 corrupt payloads (malformed JSON lines / out-of-range values)
curl -s -X POST localhost:9001/inject \
  -H 'Content-Type: application/json' \
  -d '{"scenario": "corrupt", "params": {"count": 5, "mode": "mixed"}}'
# mode: "malformed" | "out_of_range" | "mixed" (default)

# 10 events delayed 5 s (arrive out of order, keep original ts+seq)
curl -s -X POST localhost:9001/inject \
  -H 'Content-Type: application/json' \
  -d '{"scenario": "late", "params": {"count": 10, "delay_s": 5}}'

# Field rename for 15 s: heart_rate_bpm -> hr_bpm, spo2_pct -> spo2 (then reverts)
curl -s -X POST localhost:9001/inject \
  -H 'Content-Type: application/json' -d '{"scenario": "schema-change"}'

# Everything at once
curl -s -X POST localhost:9001/inject \
  -H 'Content-Type: application/json' -d '{"scenario": "combined"}'
```

Each `inject` returns `{"ok": true, "anomaly_id": "a-0007", ...}`. The
`anomaly_id` keys into `control-record.jsonl`.

### `POST /reset` — back to normal

```bash
curl -s -X POST localhost:9001/reset
```

Clears all active failures and returns to the clean profile stream.

### `GET /control-record?limit=50` — ground-truth log

```bash
curl -s 'localhost:9001/control-record?limit=5' | python3 -m json.tool
```

Same content as the `control-record.jsonl` file on disk.

## Profiles

| Preset | Devices | Rate/device | Total throughput | Use |
|---|---|---|---|---|
| `normal-10` | 10 | 1 Hz | ~10 ev/s | Development, debugging |
| `normal-50` | 50 | 1 Hz | ~50 ev/s | Integration testing |
| `soak-200` | 200 | 1 Hz | ~200 ev/s | Soak / performance testing |

Select via `--profile` at startup or `POST /profile` at runtime.

## Scenarios

| Scenario | What happens | Defaults |
|---|---|---|
| `normal` | Clean stream (also the `/reset` target) | — |
| `dropout` | A device goes silent; resumes automatically | `window_s: 10`, random device |
| `corrupt` | Malformed JSON lines and/or out-of-range values replace normal events | `count: 5`, `mode: "mixed"` |
| `late` | Events held back, then arrive out of order (original `ts`/`seq` kept) | `count: 10`, `delay_s: 5` |
| `schema-change` | `heart_rate_bpm`→`hr_bpm`, `spo2_pct`→`spo2`; old names dropped; auto-reverts | `window_s: 15` |
| `combined` | Dropout + corrupt + late + schema-change concurrently | (see API) |

Run one at startup: `python3 emulator.py --scenario dropout --seed 7`.
`--seed` makes anomaly *selection* (which device, which values) deterministic;
wall-clock timing still varies.

## Control record (`control-record.jsonl`)

One JSON object per line, appended in real time. Every injected anomaly is
logged twice where applicable (start and end/revert), so you can score your
detection: did you flag the right device, the right window, the right count?

```json
{"ts": "2026-10-01T12:00:01.123Z", "kind": "anomaly", "scenario": "dropout",
 "anomaly_id": "a-0007",
 "details": {"device_id": "pulse-dev-003", "window_s": 10,
             "first_missing_seq": 4813,
             "note": "device silent; internal seq keeps counting"}}
```

`kind` is one of `lifecycle` (stream start/stop), `control` (profile changes,
resets, combined-scenario bookkeeping), or `anomaly` (the ground truth).

## Ports & CLI reference

| Flag | Default | Meaning |
|---|---|---|
| `--data-port` | 9000 | TCP port for newline-delimited JSON telemetry |
| `--control-port` | 9001 | HTTP port for the control API |
| `--host` | 0.0.0.0 | Bind address for both ports |
| `--profile` | normal-10 | `normal-10` / `normal-50` / `soak-200` |
| `--scenario` | normal | Scenario injected automatically at startup |
| `--seed` | none | RNG seed for deterministic anomaly selection |
| `--control-record` | control-record.jsonl | Path of the JSONL ground-truth log |

## Troubleshooting

- **Connection refused on 9000/9001**: the emulator isn't running, or (Docker)
  you forgot `-p 9000:9000 -p 9001:9001`.
- **No data after connect**: the stream may be `stop`ped — `POST /start`.
- **Garbled lines**: that's the point during `corrupt` scenarios — your
  pipeline should handle them. Check `GET /status` → `active_failures`.
- **Schema looks wrong**: a `schema-change` window may be active; it reverts
  automatically and both transitions are in the control record.
