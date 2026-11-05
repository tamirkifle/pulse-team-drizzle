# ADR-0008: Deployment

## Status

Accepted · partner 2026-10-07, 2026-10-15

On Oct 7 the partner signed off the environment: team laptops with Docker, $0 cloud.
On Oct 15 he approved the deployment view: one Compose network on one laptop. The
rules below (profiles, memory limits, fitting the smallest team laptop) are team Draft.

Deciders: Aryan Singh · Date: 2026-10-12

## Context

The partner requires Docker packaging. The deployment must meet four needs:

- **M5:** a member who did not write the setup gets from a fresh clone to a running
  stack in 30 minutes or less, using only the README
  ([requirements](../../requirements.md#metrics)).
- **Laptop size:** the demo laptop has 16 GB, and the fallback laptop may have less.
- **One clock:** all delay measurements should use a single clock.
- **Cost:** $0 cloud.

## Options

- **Docker Compose on one host.** Chosen (MVP §3).
- **Kubernetes on kind, with Helm.** Rejected for the core. It is more setup than M5
  allows, and it is kept as a stretch goal.
- **Native processes.** Rejected. Setup differs on every laptop, which fails M5.

## Decision

- **Docker Compose, one host, one network** (`pulse`).
- **`make up` starts the core stack.** Optional parts sit behind Compose profiles:
  `tools` (the console, which exists) and `comparison` (Spark, planned). What goes in
  the demo profile is a separate decision ([L-demo-profile](../log.md)).
- **The stack must fit the smallest team laptop**, not the largest.
- **Every service gets a memory limit and a healthcheck.**
- **The emulator is vendored unmodified**, with checksums, so a fresh clone runs with
  no extra download.
- **Details** (services, ports, images, limits) are in
  [deployment](../../architecture/deployment.md).

## Consequences

- **Everything runs on one machine**, so one clock covers every timestamp in a
  measured run.
- **Docker Desktop caps the emulator at about 880 ev/s.** That is far above the
  ≈143 ev/s workload, but higher-rate tests run natively.
- **Profiles keep the demo small**, and they keep the console (a second direct
  reader) out of measured runs.

## Evidence

- **Core footprint:** the core stack (Kafka, emulator, connector) idles at 461 MB
  ([T41](../../benchmarks.md#tests)).
- **Docker Desktop allocation:** 3.83 GB on an 8 GB laptop
  ([T40](../../benchmarks.md#tests)).
- **Emulator ceiling in Docker Desktop:** ≈880 ev/s at any CPU limit
  ([T25](../../benchmarks.md#tests)). Scaling out over several containers is linear
  ([T26](../../benchmarks.md#tests)).

## Revisit when

The full core stack needs more than 3.5 GB in Docker.
