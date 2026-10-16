# T09 Flink spike (risk R1)

A minimal PyFlink job that reads emulator events from Kafka and counts events per device every 10 s.
This is a standalone test setup for the Processing pod. It is **not** the team stack (T07).

```
emulator --TCP 9000--> forwarder --> Kafka (topic spike-events) --> Flink job --> TaskManager log
```

- `forwarder/`: throwaway copy of emulator lines into Kafka. **Not** the real connector (T06).
- `flink/`: Flink 1.20 image with PyFlink and the Kafka connector.
- `job/count_per_device.py`: the Flink job. Lines that aren't valid JSON are counted as `_unparsed`, not dropped.

## Run

Needs Docker, and the emulator package next to this repo at `../pulse-emulator`.
If it's somewhere else, set `EMULATOR_DIR` to its path.

```bash
cd src/processing/spike
docker compose up --build -d          # first build takes a few minutes (installs PyFlink)
docker compose logs -f taskmanager    # every 10 s: (pulse-dev-001,10) ... one line per device
```

- Flink web UI: http://localhost:8081
- Test bad data:
  ```bash
  curl -s -X POST localhost:9001/inject -H 'Content-Type: application/json' \
    -d '{"scenario": "corrupt", "params": {"count": 5, "mode": "malformed"}}'
  ```
  The log then shows `(_unparsed,5)`.
- Stop: `docker compose down`

## Result (Oct 15, 2026)

| | |
|---|---|
| Environment | MacBook Pro M1 Pro, Docker Desktop (≈8 GB for Docker) |
| Workload | Emulator `normal-10`, seed 42 (10 devices, 1 Hz each) |
| Duration | About 2 minutes |
| Method | Read the TaskManager log for counts per device per 10 s processing-time window |

- Job state `RUNNING`.
- All 10 devices appear, with 9–10 events per full window (expected about 10 at 1 Hz).
- `corrupt` (5 malformed lines, anomaly `a-0003`) appeared as `(_unparsed,5)`, and the job kept running.

Not tested yet: checkpoints and restart, event time, de-duplication. Those are for T18 and T24.

## Moving into the team pipeline (after T07 is merged)

The job code stays the same. Only two settings change:
- `KAFKA_BOOTSTRAP`: the team Kafka address
- `KAFKA_TOPIC`: `valid-events` [architecture diagram]

Add the Flink jobmanager and taskmanager services to the team Docker Compose together with Aryan (his file).
The forwarder isn't needed there.

## Build note (M1 / ARM)

PyFlink's `pemja` package has to be compiled on ARM, and that needs JDK headers. The Flink image only has a JRE, so the Dockerfile installs `openjdk-17-jdk-headless` for the build.
