# Deployment

Pulse runs as a single Docker Compose project on one host
([ADR-0008](../decisions/adr/0008-deployment.md)). `make up` starts the core stack,
and `make help` lists everything else. This file lists every service, both the ones
that exist and the ones that are planned, so each pod knows where its service fits
and what it may use.

The Compose project is named `pulse`. All services share one bridge network,
`pulse`, and reach each other by service name, for example `kafka:9092`.

## Services

| service | image | profile | ports (host:container) | depends on | memory limit | healthcheck | status |
|---|---|---|---|---|---|---|---|
| `emulator` | `pulse-emulator:v1` (built from the vendored `emulator/`) | default | 9000:9000 (data), 9001:9001 (control) | — | 256 MB | `GET /status` | exists |
| `kafka` | `apache/kafka:3.9.0` (KRaft) | default | 29092:29092 (host clients); containers use `kafka:9092` | — | 1 GB (heap 512 MB) | `kafka-broker-api-versions.sh` | exists |
| `topics` | `apache/kafka:3.9.0` (one-shot) | default | — | kafka healthy | 256 MB | runs once, then exits | exists |
| `kafka-exporter` | `danielqsj/kafka-exporter:v1.10.0` (consumer lag per group) | default | — (Prometheus scrapes `kafka-exporter:9308`) | kafka healthy | 64 MB | `/healthz` | exists (REL-03) |
| `connector` | `pulse-py:dev` | default | — | emulator healthy, topics done | 256 MB, 1 CPU | `/metrics` answers | exists (ING-02, ING-08, ING-07) |
| `console` | `pulse-console:dev` | `tools` | 8080:8080 | emulator healthy | 256 MB | — | exists |
| `validator` | `pulse-py:dev` (same image as the connector) | default | — | kafka healthy, topics done | 256 MB | `/metrics` answers | exists (ING-04, ING-07) |
| `ingest-sink` | `pulse-py:dev` (same image as the connector) | default | — | kafka, timescaledb healthy; topics done | 256 MB | `/metrics` answers | exists (ING-05) |
| `flink-jobmanager` | `pulse-flink:1.20.0` (built from `infra/flink/`: `flink:1.20.0-java17` + PyFlink + Kafka connector 3.3.0-1.20) | default | 8082:8081 (Flink UI) | kafka healthy | 896 MB (Flink `process.size` 512 MB) | REST `/overview` | exists (REL-02) |
| `flink-taskmanager` | `pulse-flink:1.20.0` (same image), 2 slots | default | — | flink-jobmanager healthy | 1.25 GB (Flink `process.size` 1 GB) | registered with the JobManager | exists (REL-02) |
| `flink-client` | `pulse-flink:1.20.0` (one-shot `flink` CLI) | `tools` | — | flink-jobmanager healthy | 512 MB | runs once, then exits | exists (REL-02) |
| `flink-job` | `pulse-flink:1.20.0` (one-shot, `infra/flink/submit-job.sh`) | default | — | flink-taskmanager, timescaledb healthy, topics done | 512 MB | runs once, then exits; submits `job/thin_slice.py` unless it is running | exists (#71) |
| `timescaledb` | `timescale/timescaledb:2.17.2-pg16`, database and user `pulse` | default | 5432:5432 | — | 512 MB | `pg_isready` | exists (REL-02) |
| `prometheus` | `prom/prometheus:v3.5.0`, 2-day retention | default | 9090:9090 | — | 256 MB | `/-/ready` | exists (REL-02) |
| `grafana` | `grafana/grafana-oss:11.6.0`, 1 s minimum refresh | default | 3000:3000 | timescaledb, prometheus healthy | 256 MB | `/api/health` | exists (REL-02) |
| `spark` | `pulse-spark:3.5.3` (built from `infra/spark/`: `apache/spark:3.5.3-python3` + Kafka connector + psycopg), `local[2]`, 1.5 GB driver | `comparison` | 4040:4040 (UI) | kafka, timescaledb healthy; topics done | 2 GB, 2 CPUs | UI lists the app | exists (REL-05) |
| `pulsectl` | `pulse-py:dev` (one-shot CLI: `run start`, `dlq replay`) | `tools` | — | emulator, kafka, timescaledb healthy; topics done | 128 MB | runs once, then exits | exists (ING-09, ING-06) |

The memory limits marked *target* are budgets, not measurements.

## Profiles

| profile | services | when |
|---|---|---|
| default (no profile) | emulator, kafka, topics, connector, validator, ingest-sink, Flink, TimescaleDB, Prometheus, Grafana | `make up`: the core pipeline |
| `tools` | console, pulsectl, flink-client | Operator tools. The console is a second direct reader of the emulator, so never run it during a measured run. |
| `comparison` | spark | Only for the engine comparison ([L-comparison](../decisions/log.md)). `make comparison` starts it next to the core stack. |

`docker-compose.profiling.yml` is an override for the M7 profiling runs
([test plan](../test-plan.md#profiling-method)): TimescaleDB loads
`pg_stat_statements`. Use it with
`COMPOSE_FILE=docker-compose.yml:docker-compose.profiling.yml`; the demo never does.

The demo is meant to be the core pipeline only ([L-demo-profile](../decisions/log.md),
Draft).

## Published ports

Every port in the table above is published on `127.0.0.1` only, so the stack is not
reachable from the LAN with its default passwords (Grafana `admin/admin`, TimescaleDB
`pulse/pulse`) or Prometheus's admin API. To open it on purpose, for example for a
demo from another machine, set `BIND_ADDR=0.0.0.0`.

## Kafka listeners

- **Inside the network:** `kafka:9092`. All services use this.
- **From the host:** `localhost:29092`, through the `EXTERNAL` listener. A client on
  the host can produce and consume without rebuilding a container.
- Topics and their settings are in [ADR-0005](../decisions/adr/0005-event-log.md)
  and `infra/kafka/create-topics.sh`.

## Prometheus targets

Every source in the [metrics contract](../contracts/metrics.md) has a job in
`infra/prometheus/prometheus.yml`. `make targets` shows which are up.

| job | target | metrics | status |
|---|---|---|---|
| `kafka-exporter` | `kafka-exporter:9308` | `kafka_consumergroup_lag` per group and partition | up |
| `flink` | `flink-jobmanager:9249`, `flink-taskmanager:9249` | busy time, backpressure, checkpoint duration, restarts | up |
| `connector` | `connector:8000` | `pulse_connector_*`, `pulse_stage_delay_seconds{stage="ingest"}` | up |
| `validator` | `validator:8000` | `pulse_validator_*`, `pulse_stage_delay_seconds{stage="validate"}` | up |
| — | reconciliation job | `pulse_reconciliation_unexplained` | added with PRC-05 |

`kafka_consumergroup_lag` is `-1` for a partition where the group has no committed
offset yet, so a panel sums `kafka_consumergroup_lag >= 0`. Flink commits its offsets
only on a checkpoint, so its group's lag moves in steps of up to one checkpoint (10 s).

## The shared Python image

All Python services (connector, validator, ingest sink, replay, reconciliation,
`pulsectl`) share one image, `pulse-py:dev`
([ADR-0004](../decisions/adr/0004-ingestion-stack.md), Draft). Each service is a
different `command:` in that image (`src/ingestion/Dockerfile`), built once and
reused rather than rebuilt per service.

## Where each pod's files go

The services above are the skeleton (REL-02). Each pod fills its own in from its folder,
with no change to `docker-compose.yml`:

| what | put it in | mounted at | picked up |
|---|---|---|---|
| Flink jobs (Processing) | `src/processing/` | `/opt/pulse/processing` on `flink-client` and `flink-job` | `make up` submits `job/thin_slice.py` once (`FLINK_JOB= make up` skips it). Any other job: `make flink-run JOB=<job>.py` (path relative to `src/processing/`); `make flink-jobs` lists them |
| Database schema (STO-01) | `src/storage-serving/timescaledb/init/*.sql` | `/pulse-init` on `timescaledb` | Once, in file-name order, on the first start with an empty volume. After a change: `make db-reset`, which drops only the database's volume. (`make clean` deletes every volume, Kafka's data included.) |
| Grafana data sources and dashboards (STO-02) | `src/storage-serving/grafana/provisioning/` (`datasources/`, `dashboards/`) | `/etc/grafana/provisioning` | On every Grafana start |
| Prometheus scrape targets (REL-03) | `infra/prometheus/prometheus.yml` | `/etc/prometheus/prometheus.yml` | On restart, or `curl -X POST localhost:9090/-/reload` |

The schema runs through `infra/timescaledb/010_pulse_schema.sh`, not by mounting the
folder over `/docker-entrypoint-initdb.d`. Its last step writes `pulse_meta.init_done`,
and the healthcheck needs that row, so a schema file that fails leaves the database
**unhealthy** rather than healthy with a partial schema. The healthcheck also connects
over TCP (`pg_isready -h localhost`), because the temporary server that runs the init
scripts listens only on the socket. That directory holds the image's own scripts
that create the `timescaledb` extension and tune memory, and a folder mount would hide
them.

**Flink memory.** Each Flink container's limit sits above Flink's own `process.size`,
because the JVM runs past that budget (thread stacks, compiled code) and the
TaskManager's Python workers need room too. With both equal, the containers hit
their limits thousands of times under the spike job ([T43](../benchmarks.md#tests)).
**The thin-slice job on `make up` (#71).** `flink-job` runs `infra/flink/submit-job.sh`
after Flink and the database are healthy. It submits `job/thin_slice.py` only if no
`prc-02-thin-slice` job is running, so a second `make up` keeps the one that is.
Because one-shots exit, `docker compose up --wait` reports `flink-job exited (0)` as an
error; use `make up`. A second `make up` must not recreate Flink either, or the job is
lost: the comment at the top of `docker-compose.yml` explains how the images keep their IDs.

Jobs are submitted from the separate `flink-client` container, so the `flink run`
client (a JVM plus Python, about 215 MB) never shares the JobManager's memory.

Flink keeps checkpoints in the `flink-checkpoints` volume (`/opt/flink/checkpoints`),
shared by the JobManager and the TaskManager, so a killed TaskManager (F2) can restore.

**Spark (comparison only).** The `spark` service runs one job,
`src/processing/comparison/spark_slice.py`, and splits the work as the pipeline does
([L-comparison-late](../decisions/log.md)): it upserts each `valid-events` event into
`telemetry_spark` with Flink's key and upsert, and `telemetry_spark_1m`, defined like
`telemetry_1m`, computes the minute. So duplicates land on one row, and no event is
dropped, however late: Spark has no windows, no watermark and no state that grows.
The job creates both from `comparison/spark_tables.sql` on start; they are not in the
init SQL or the [database contract](../contracts/database.md), and
`make comparison-drop` removes them. A fresh run reads from the earliest offsets
(`STARTING_OFFSETS`), so it sees the same input Flink does, at most 10,000 events
per micro-batch (`MAX_OFFSETS_PER_TRIGGER`): with no cap the first batch is the whole
topic, and one of millions of events never finishes in 2 GB. Its checkpoint is inside
the container: a restart resumes, and `docker compose rm -sf spark` plus
`make comparison-drop` give the next run a fresh start. Before comparing the two
aggregates, refresh both over the run (`CALL refresh_continuous_aggregate(...)`): a
backlog read in seconds can be half-stored when the minute policy refreshes, and that
minute stays stale until the next refresh. The Kafka connector and
psycopg are baked into the image, so nothing is downloaded at submit time. Its 2 GB
ceiling is a ceiling, not usage: check the whole stack with `make mem` while it runs. Spark
takes about one core at `soak-200`, so for a measured run stop the engine not being
measured, and the two never compete for CPU (R5).

## Resources

- **Measured:** with Flink, TimescaleDB, Prometheus and Grafana added, the stack idles
  at about 1.3 GB ([T42](../benchmarks.md#tests)). Docker Desktop on an 8 GB laptop gets
  3.83 GB ([T40](../benchmarks.md#tests)).
- **Measured with the REL-03 targets** and the PRC-02 thin-slice job running: about
  2.66 GB, with the TaskManager peaking at 1,134 MB of its 1,280 MB limit
  ([REL-03-mem](../benchmarks.md#tests)).
- **Measured at `soak-200` on the demo laptop** over 30 min: at most 2.6 GB at once.
  The cgroup peaks come closest to the limits in the TaskManager (1,096 of 1,280 MB),
  Kafka (928 of 1,024 MB) and TimescaleDB (474 of 512 MB, page cache included), with
  0 OOM kills ([REL-06-soak](../benchmarks.md#tests)).
- **Limits are ceilings, not usage.** The default profile's ceilings add up to
  about 5.2 GB for the services that exist, plus 0.25 GB of target for the ingest sink.
- **Target:** actual usage, measured with `make mem`, stays under **3.5 GB**, so the
  stack fits the smallest team laptop. This is the trigger in ADR-0008. Measure it
  each time a planned service lands, and lower its ceiling if needed.
- **All Section 9 numbers come from the demo laptop** ([L-measure-env](../decisions/log.md),
  Draft).

## Open questions

None at the moment: the Spark image (REL-05) is now pinned above, like the rest.
