# Pulse · Team Drizzle

A trustworthy, real-time data platform for wearable devices, built for the Northeastern Experience
Expo, Fall 2026, with industry partner Rahul Suryodai (Meta).

Pulse reads telemetry from a wearable-device emulator, checks every event, keeps bad events in a
dead-letter queue where they can be inspected and replayed, stores history, and shows a live view.
The whole stack runs with Docker Compose.

## Quickstart: from a fresh clone to the live view

About 5–10 minutes the first time, mostly downloading and building images (about 3 minutes to build on an M-series Mac). Every step is a command
you can copy.

### 1. What you need

- **Docker Desktop**, open and running. Use a recent version (Docker Engine 25 or
  newer): with Docker 24, the Flink image fails to build on `ADD --checksum`.
- **Git** and **make**. On Windows, run everything inside **WSL 2 (Ubuntu)**.
- **8 GB of RAM** is enough. The stack idles at about 1.3 GB, peaks at about 2.6 GB at
  `soak-200`, and aims to stay under 3.5 GB ([deployment](docs/architecture/deployment.md#resources)).

### 2. Get the code

```bash
git clone https://github.com/tamirkifle/pulse-team-drizzle.git
cd pulse-team-drizzle
git checkout v1.0
```

`v1.0` is the hand-off release. Work happens on `development`.

### 3. Check the ports are free

```bash
make preflight
```

Every port should say `free`. If one is in use, see [Troubleshooting](#troubleshooting).

### 4. Start the stack

```bash
make up
```

This builds the images and starts the core pipeline: emulator, Kafka, connector,
Flink, TimescaleDB, Prometheus and Grafana. It ends by printing where everything is
(`make ports` prints it again). Check the services:

```bash
docker compose ps
```

The long-running services should say `healthy` or `running`. `topics` and
`flink-job` run once and exit; that is expected. `flink-job` submits the processing
job (`job/thin_slice.py`), and only if it is not already running, so running `make up`
again is safe.

### 5. Open the live view

Give it about a minute after `make up` (if the page says *connection refused*, Grafana is still starting). Then open <http://localhost:3000> and log in with `admin` / `admin` (skip the password
change). Go to **Dashboards → Pulse → Pulse · Live view**. **Pulse · Trust and health**
(stored, DLQ by reason, unaccounted, ingest rate, lag, end-to-end delay) and
**Pulse · History** are in the same folder.

`make up` also starts the processing job, so within about a minute the live view shows
the emulator's 10 devices as **active**, with freshness under 5 s. To check the job is
running:

```bash
make flink-jobs                      # prc-02-thin-slice (RUNNING)
```

If it is not there, `docker compose logs flink-job` says why (the
`WARNING: Unknown module: jdk.compiler` lines are harmless).

To check the dashboard on its own, without the pipeline, you can also load five sample
devices (four active, one silent):

```bash
docker exec -i pulse-timescaledb psql -U pulse -d pulse < src/storage-serving/timescaledb/checks/sample_device_state.sql
```

The active ones turn silent after 5 s unless you run it again. Remove them with:

```bash
docker exec pulse-timescaledb psql -U pulse -d pulse -c "DELETE FROM device_state WHERE source_id = 'sample';"
```

### 6. Use it

| To | Run |
|---|---|
| Start a measured run at 200 devices | `make reset`, then `make run-start PROFILE=soak-200` (prints the `run_id`) |
| Inject a failure | `make f1` (bad-data burst) or `make f2` (Flink TaskManager killed); each is timed and written to `src/reliability-devops/drills/results/`. By hand: `curl -X POST localhost:9001/inject -H 'Content-Type: application/json' -d '{"scenario":"dropout"}'` ([emulator](emulator/README.md)) |
| Replay the DLQ after a fix | `make dlq-replay ARGS="--run <run_id> --reason missing_field"` ([ADR-0009](docs/decisions/adr/0009-dlq-replay-path.md)) |
| Account for every event of a run | `make recon-final RUN=<run_id>` after the next run has started; exit 0 means 0 unexplained |
| Run the 30-min M1 check | `src/processing/reconciliation/m1.sh 30` |
| Operate it day to day | the [runbook](docs/runbook.md) |

### 7. Get at the data

| Data | Where |
|---|---|
| Events, current state, DLQ, accounting | TimescaleDB: `make psql`, then tables `telemetry` (every stored event), `telemetry_1m` (minute history), `device_state` (latest per device), `dlq_events` (rejected events and their reason), `ingest_ledger` (connects, disconnects, gaps), `reconciliation_final` (each run's final count) |
| Raw stream | Kafka topics `raw-events`, `ingest-ledger`, `valid-events`, `dlq-events`: `make topics`, `make tail-raw`, `make counts` |
| Health metrics | Prometheus at <http://localhost:9090>; the Grafana dashboards above |
| Field meanings | the [data contracts](docs/contracts/README.md) |

### 8. Stop

```bash
make down    # stop everything, keep the data
make clean   # stop everything and delete ALL data, Kafka's included
```

### Troubleshooting

| What you see | Cause | What to do |
|---|---|---|
| `Cannot connect to the Docker daemon` | Docker Desktop is not running | Open Docker Desktop, wait until it says *running*, and try again |
| `make preflight` shows a port in use | Another program, or an old container, holds it | Stop that program, or move ours, for example `GRAFANA_PORT=3300 make up`. Each port has a variable: `GRAFANA_PORT`, `TIMESCALEDB_PORT`, `PROMETHEUS_PORT`, `KAFKA_PORT`, `FLINK_UI_PORT`, `EMULATOR_DATA_PORT`, `EMULATOR_CONTROL_PORT` |
| Port 5432 in use | A local PostgreSQL is running | Stop it, or `TIMESCALEDB_PORT=5433 make up` |
| Grafana cannot bind port 3000 on Windows (`An attempt was made to access a socket in a way forbidden`) | Windows reserves that port | `GRAFANA_PORT=3300 make up`, then open <http://localhost:3300> |
| `timescaledb` stays unhealthy | An old database volume, or a schema change since it was created | `make db-reset` (drops only the database; Kafka's data stays) |
| No **Pulse** folder in Grafana | Grafana started before the provisioning files were there | `docker compose restart grafana` |

The [runbook](docs/runbook.md) has the rules for measured runs.

## Where to find what

| | |
|---|---|
| Start the stack | `make up` (see `make help`) and the [runbook](docs/runbook.md) |
| What the docs are and which one wins | [docs/README.md](docs/README.md) |
| What we must deliver | [docs/requirements.md](docs/requirements.md) |
| How it fits together | [docs/architecture/README.md](docs/architecture/README.md) |
| Why it is built this way | [docs/decisions/](docs/decisions/) |
| What each pod consumes and produces | [docs/contracts/](docs/contracts/README.md) |
| Who builds what, and when | [docs/plan/](docs/plan/tasks.md) |
