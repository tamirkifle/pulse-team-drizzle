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
| `kafka` | `apache/kafka:3.9.0` (KRaft) | default | 9092:9092 today; 29092 for host clients (pending) | — | 1 GB (heap 512 MB) | `kafka-broker-api-versions.sh` | exists |
| `topics` | `apache/kafka:3.9.0` (one-shot) | default | — | kafka healthy | 256 MB | runs once, then exits | exists |
| `connector` | `pulse-connector:dev` (to become `pulse-py`) | default | — | emulator healthy, topics done | 256 MB, 1 CPU | not yet | exists (placeholder) |
| `console` | `pulse-console:dev` | `tools` | 8080:8080 | emulator healthy | 256 MB | — | exists |
| `validator` | `pulse-py` | default | — | kafka healthy, topics done | 256 MB (target) | `/metrics` answers | planned |
| `dlq-sink` | `pulse-py` | default | — | kafka, timescaledb healthy | 256 MB (target) | `/metrics` answers | planned |
| `flink-jobmanager` | Flink (version to pin) | default | 8082:8081 (Flink UI, proposed) | kafka healthy | 512 MB (target) | REST `/overview` | planned |
| `flink-taskmanager` | Flink (same image) | default | — | flink-jobmanager | 1 GB (target) | — | planned |
| `timescaledb` | `timescale/timescaledb` (version to pin) | default | 5432:5432 | — | 512 MB (target) | `pg_isready` | planned |
| `prometheus` | `prom/prometheus` (version to pin) | default | 9090:9090 | — | 256 MB (target) | `/-/ready` | planned |
| `grafana` | `grafana/grafana` (version to pin) | default | 3000:3000 | timescaledb, prometheus | 256 MB (target) | `/api/health` | planned |
| `spark` | Spark (version to pin) | `comparison` | 4040:4040 (UI) | kafka healthy | 2 GB (target) | — | planned |
| `pulsectl` | `pulse-py` (one-shot CLI) | `tools` | — | kafka, timescaledb | 128 MB (target) | — | planned |

The memory limits marked *target* are budgets, not measurements.

## Profiles

| profile | services | when |
|---|---|---|
| default (no profile) | emulator, kafka, topics, connector, validator, dlq-sink, Flink, TimescaleDB, Prometheus, Grafana | `make up`: the core pipeline |
| `tools` | console, pulsectl | Operator tools. The console is a second direct reader of the emulator, so never run it during a measured run. |
| `comparison` | spark | Only for the engine comparison ([L-comparison](../decisions/log.md)) |

The demo is meant to be the core pipeline only ([L-demo-profile](../decisions/log.md),
Draft).

## Kafka listeners

- **Inside the network:** `kafka:9092`. All services use this.
- **From the host:** `localhost:29092`. This needs an `EXTERNAL` listener, which is
  pending on the boilerplate PR. Until it lands, host clients cannot reach Kafka,
  and anything that talks to Kafka must run in a container.
- Topics and their settings are in [ADR-0005](../decisions/adr/0005-event-log.md)
  and `infra/kafka/create-topics.sh`.

## The shared Python image

All Python services (connector, validator, DLQ sink, replay, reconciliation,
`pulsectl`) are planned to share one image, `pulse-py`
([ADR-0004](../decisions/adr/0004-ingestion-stack.md), Draft). Each service is a
different command in that image. Today the connector still builds its own
placeholder image.

## Resources

- **Measured:** the core stack that exists today (Kafka, emulator, connector) idles
  at 461 MB ([T41](../benchmarks.md#tests)). Docker Desktop on an 8 GB laptop gets
  3.83 GB ([T40](../benchmarks.md#tests)).
- **Limits are ceilings, not usage.** The default profile's ceilings add up to
  about 4.5 GB: 1.5 GB for the services that exist (emulator, Kafka, connector), plus
  3.0 GB of targets for the planned ones.
- **Target:** actual usage, measured with `make mem`, stays under **3.5 GB**, so the
  stack fits the smallest team laptop. This is the trigger in ADR-0008. Measure it
  each time a planned service lands, and lower its ceiling if needed.
- **All Section 9 numbers come from the demo laptop** ([L-measure-env](../decisions/log.md),
  Draft).

## Open questions

- **The Flink UI port.** Flink's default port 8081 is also the port the Gate 1
  ingestion demo used for the connector's admin API. The proposal is to publish the
  Flink UI on host port 8082 and keep 8081 free.
- **Image versions** for Flink, TimescaleDB, Prometheus, Grafana and Spark need to be
  pinned, and each must be multi-arch, because the team has both Apple Silicon and
  x86 laptops.
- **Connector healthcheck.** Does the connector expose `/metrics` (and a health
  endpoint), and on which port?
