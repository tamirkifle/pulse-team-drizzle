# Runbook

Owner: the Reliability/DevOps pod. Three of the four rules below come
from behaviour the emulator does **not** document. All were measured.

## Rules for any measured run

### 1. `POST /reset` first
Injected failures do **not** drain when a client disconnects. `/status` keeps
showing a pending corrupt/late backlog, so the next run inherits the previous
run's anomalies and the reconciliation is wrong.

```bash
make reset
```

### 2. Never `POST /profile` during a run
It resets **every device's `seq` to 1**, even when the preset is unchanged.
A reconciliation spanning that point sees all devices jump backwards, which reads
as mass duplication. Measured 2026-10-09: seq went 9 → 2 on an identical preset.

Start the run deliberately with `make run-start PROFILE=soak-200`, which calls `/profile` and prints
the new `run_id` ([runs](contracts/raw-events.md#runs)), then leave it alone.

### 3. Confirm the ports are free
A stale Docker container will hold 9000/9001 and silently shadow a fresh
emulator, which dies with `EADDRINUSE` while everything *looks* fine. `pkill` does
not kill a container.

```bash
make preflight
```

### 4. Stop the console before the clock starts
`pulse-console` is a **second direct reader** of port 9000. Measured cost: −1 % at
200 ev/s, −40 % near the emulator's ceiling. It is behind the `tools` profile for
this reason and never starts with `docker compose up`.

## Three things that all look like "no data"

| Signature | Cause | What to do |
|---|---|---|
| `Connection refused` | Emulator stopped; it closes port 9000 | Retry. Not a loss. |
| Socket open, no data | **Silent eviction** — a slow reader is dropped without the socket closing | Reconnect, write a gap to `ingest-ledger`. Pipeline-side. |
| Data flowing, `seq` jumps | Real dropout at the source | Source-side loss. Unrecoverable. |

Only the middle one is our fault. Telling them apart is what keeps the
reconciliation honest.

## Measured facts

Measured numbers live in [benchmarks.md](benchmarks.md#tests), so there is one copy.
The ones this runbook relies on are rows T40 (emulator rate and footprint, Docker Desktop allocation), T09 (reconciliation, untrustworthy share) and T41 (stack footprint). Device ids above 999 are valid since Rahul's Oct 15 schema fix ([L-ids](decisions/log.md)).

## Measured stack footprint

The core stack (Kafka, emulator, connector) idles at 461 MB with `make mem` ([T41](benchmarks.md#tests)).

So the **core** stack is comfortable even on an 8 GB laptop. The open question is
what Flink (JobManager + TaskManager), TimescaleDB, Prometheus and Grafana add on
top. Measure before assuming, and keep the `demo` profile a subset: R4's fallback
is a second laptop running the same stack, so the demo must fit the smallest
machine on the team, not the largest.

## A seq gap is not data loss

It decomposes into three different things with three different answers:

- **dropout** → gone at the source, unrecoverable, count it
- **malformed** → payload destroyed on the wire, unrecoverable, inspect it in the DLQ
- **late** → arrived out of order; recoverable by widening the watermark

Counting the gap gives a number. Classifying it gives the truth. The two differed
by 56 % in testing.
