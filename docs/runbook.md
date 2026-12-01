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
The whole core pipeline, Flink, TimescaleDB, Prometheus and Grafana included, uses at
most 2.6 GB at `soak-200` on the demo laptop ([REL-06-soak](benchmarks.md#tests)),
under the 3.5 GB target. The TaskManager and TimescaleDB come closest to their own
limits.

Keep the demo the core pipeline only: R4's fallback is a second laptop running the
same stack, so the demo must fit the smallest machine on the team, not the largest.
Measure it there with `make bench ARGS="mem"` (the [dry run](#demo-dry-run-rel-08)).

## A seq gap is not data loss

It decomposes into three different things with three different answers:

- **dropout** → gone at the source, unrecoverable, count it
- **malformed** → payload destroyed on the wire, unrecoverable, inspect it in the DLQ
- **late** → arrived out of order; recoverable by widening the watermark

Counting the gap gives a number. Classifying it gives the truth. The two differed
by 56 % in testing.

## Failure drills: F1 and F2

The two agreed failures ([test plan](test-plan.md#failure-scenarios)), scripted and
timed by `make f1` and `make f2` (REL-04,
[`drills/`](../src/reliability-devops/drills/README.md)). Each makes 3 runs on
`soak-200` by default (`RUNS=`, `PROFILE=`). Every run starts its own run with
`POST /reset` and `make run-start`, so rules 1 and 2 hold. The timings are in
[benchmarks](benchmarks.md#tests).

### F1: bad-data burst

**See it:** the health view's **DLQ by reason (this run)** panel fills:
`malformed_json` and `out_of_range` from the corrupt events, and `missing_field`
from the rename. During the rename window every event is renamed, so the live view
shows nothing new until the rename reverts. That is the impact, not a stall.

**Recover:**

1. Nothing to do for the corrupt events. They stay in `dlq_events` for inspection:
   `make psql`, then `SELECT reason_code, count(*) FROM dlq_events WHERE run_id = '<run>' GROUP BY 1;`
2. Add the rename to the validator's alias map, `src/ingestion/validator/aliases.json`
   (`hr_bpm` → `heart_rate_bpm`, `spo2` → `spo2_pct`), and raise its `version`. Never
   edit `emulator/schema.json`. The validator re-reads the file; no restart.
3. Replay the renamed rows:
   `make dlq-replay ARGS="--run <run> --reason missing_field"`
   ([ADR-0009](decisions/adr/0009-dlq-replay-path.md)). The tool, its exit codes and
   the wait a script needs after step 2 are in
   [ingestion](../src/ingestion/README.md#dlq-replay-ing-06).

**See it recovered:** the renamed rows are in `telemetry` with `origin = 'dlq_replay'`.
`make f1` times this from the first `dlq_at` of the burst, and puts `aliases.json`
back after each run.

### F2: Flink TaskManager killed

**See it:** the live view's **Freshness** passes 5 s and its devices turn silent
about 5 s after the kill. The health view's **Consumer lag** for `prc-02-thin-slice`
rises 42–55 s after it: Flink commits offsets only on a checkpoint, and the panel
shows a 30 s floor. Flink itself notices the lost TaskManager after 39–47 s (its
heartbeat timeout), and the job goes to `RESTARTING`.

**Recover:**

```bash
docker compose start flink-taskmanager     # or make up: it skips a job that is restarting
```

Docker does not restart it by itself: `docker kill` counts as a manual stop, and
`unless-stopped` then leaves the container down. Once the TaskManager registers, the
job restores its last checkpoint and reads the backlog from Kafka. The live view is
fresh again 30–80 s after the command, at `soak-200`. Nothing is lost,
and the upserts absorb what is read twice. Do not run `make flink-run` while the job
is `RESTARTING`: that starts a second copy of the job.

## Demo dry run (REL-08)

The Dec 4 dry run passes on the second laptop when every step below holds
([R4](risk-register.md): a second laptop with the same setup, plus the backup video).
Run the same steps on the demo laptop first.

1. **The machine.** `make bench ARGS="machine"` prints its block. A laptop that is not
   in `src/tools/bench/machines.json` gets a row there and in
   [benchmarks](benchmarks.md#machines) before its numbers are written down.
2. **Fresh clone to the live view**, following only the README: `make preflight`,
   `make up`, the live view fresh. Note the time against M5's 30 min.
3. **Memory.** During a `soak-200` run, `make bench ARGS="mem --save"` shows the
   total under 3.5 GB ([deployment](architecture/deployment.md#resources)) and
   0 OOM kills.
4. **The two failures.** `make f1 RUNS=1` and `make f2 RUNS=1` both pass.
5. **The backup video** plays from the laptop's disk, with no network.

On Dec 8 the stack is live 30 min before the session, or the backup video is shown
(R4's trigger).
