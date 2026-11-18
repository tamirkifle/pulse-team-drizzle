# Unified bench (REL-06)

`make bench` measures a running stack and writes one result file per run. The rows
in [benchmarks](../../../docs/benchmarks.md#the-unified-bench-rel-06) that the docs
cite come from these files.

```bash
make bench ARGS="machine"                  # this machine's block and its machine id
make bench ARGS="soak"                     # 30-min soak-200 on the running stack
make bench ARGS="stages --run <run_id>"    # delay by stage of a stored run
make bench ARGS="mem"                      # memory now, against the 3.5 GB target

# A run for a row the docs cite: its own compose project, from empty volumes
make down
COMPOSE_PROJECT_NAME=pulse-bench make bench ARGS="soak --fresh --name <label>"
```

| Subcommand | Measures | How |
|---|---|---|
| `machine` | CPU, RAM, OS, the Docker VM's CPUs and memory, the engine and Compose versions, the git sha, the emulator's sha256 | `machine.py`, read from the machine; `machines.json` gives the id |
| `soak` | Delay by stage (p50, p95, p99, max), throughput, memory and CPU per container | A fresh run (`POST /reset`, `pulsectl run start`), a warm-up, then a window of `--minutes`. Delay by stage in SQL over `telemetry` (below); `docker stats` every `--sample-s`; each container's cgroup `memory.peak` and limit hits at the end |
| `stages` | Delay by stage of any stored run, or of a window of it (`--since`, `--until`, event time) | The same SQL |
| `mem` | Memory and CPU per container now, and the total against the target | One `docker stats` sample and the cgroup peaks (`--save` writes a file) |
| `compare` | A before set of `soak` results against an after set: the median, min and max of each delay, CPU, memory and database figure, and the change of the median | Reads the result files (`--before …`, `--after …`). Exits 1 and says why when the sets differ in machine, commit, run length, profile, or a Flink job setting other than `FLUSH_MS` |

## Profiling (REL-07)

With `docker-compose.profiling.yml` (TimescaleDB loads `pg_stat_statements`), every
`soak` resets the statement stats when the window opens and records the top 12
statements when it closes. `--profile-tools` adds the rest of the
[profiling method](../../../docs/test-plan.md#profiling-method):

- **py-spy** (`infra/py-spy/`) runs next to the connector, the validator, the ingest
  sink and the TaskManager, in each one's PID namespace (`--pid container:…`,
  `SYS_PTRACE`). It samples every Python process there, the PyFlink workers
  included, for `--pyspy-s` (60 s) in the middle of the window, at `--pyspy-rate`
  (100 Hz), without pausing them. The raw stacks go next to the result
  (`…_py-spy/`). The result keeps each process's top functions by self and inclusive
  share.
- **Flink task times:** each task's busy, backpressured and idle time (ms per s),
  averaged over the window, from the Flink reporter in Prometheus.

```bash
make down
export COMPOSE_PROJECT_NAME=pulse-bench COMPOSE_FILE=docker-compose.yml:docker-compose.profiling.yml
make bench ARGS="soak --fresh --profile-tools --name baseline"
```

py-spy adds load, so the runs that measure a before/after pair leave
`--profile-tools` off but keep the override on both sides.

**What a shorter flush costs** (`flushcost.sh`, REL-07-flushcost): with only TimescaleDB
up, W writers each store `soak-200`'s rate in commits the size a flush interval
gives (33 rows at 200 ms, 8 at 50 ms), one round trip per commit, and the script
records the database's CPU, commits and WAL syncs per point. `WRITERS` picks the
points; `max_connections` (25 here) caps W.

```bash
COMPOSE_PROJECT_NAME=pulse-bench docker compose up -d --wait timescaledb
WRITERS="1 3 12 20" src/tools/bench/flushcost.sh 60
```

## How it measures

**Delay by stage** uses the formulas of the
[metrics contract](../../../docs/contracts/metrics.md#delay-by-stage): ingest
`ingested_at − ts`, validate `validated_at − ingested_at`, store
`stored_at − validated_at`, end to end `stored_at − ts`. M3 adds the live view's
refresh (≤ 1 s) to the end-to-end figure. Replayed rows (`origin = dlq_replay`) and
the `sample` source are left out, as on the health view. The window is by event
time, read on the database's clock, which the emulator shares (both run in the
Docker VM). It opens after the warm-up and closes after `--minutes`; the bench then
waits 15 s so the window's last events are stored. `events_per_s` is the stored rows
over the window.

**Memory.** `total_mem_max_mib` is the worst single sample of all containers
together, not the sum of each one's peak: containers peak at different times, and
the 3.5 GB target is about what runs at once. The cgroup peak is since the container
started, so with `--fresh` it includes the start-up and the Flink job submit.

**Database work** (`db` in the result) is each counter's change over the window and
per second, from `pg_stat_database` and `pg_stat_wal`: commits, rows inserted and
updated, WAL records, bytes, writes and syncs. It counts every client, not only the
Flink sinks, so compare it between runs of the same stack. The sinks' flush interval
(`FLUSH_MS`) shows here: the same rows in more, smaller commits.

**The Flink job's settings** (`stack.flink_job`): `FLUSH_MS`, `BATCH_ROWS`,
`CHECKPOINT_MS` and `PY_BUNDLE_MS` as Compose passed them to `flink-job`, so a result
says which value it ran with (`FLUSH_MS=200 make bench ARGS="soak --fresh"` for the
old flush). A setting that is not listed ran at its default in `thin_slice.py`.

**The machine.** A machine that is not in `machines.json` stops `soak` and `mem`,
so no result is filed under the wrong machine. Add it there and as a row in
[benchmarks](../../../docs/benchmarks.md#machines). The same laptop with a resized
Docker VM is a new machine. `--allow-unknown-machine` runs anyway, for a check you
will not cite.

**`--fresh`** runs `down -v` and `up --build` first, so every measured run starts
from empty volumes. It deletes every volume of the compose project, so it refuses
the default project, which holds the team's working data: use
`COMPOSE_PROJECT_NAME=pulse-bench`. The two projects share container names and
ports, so only one runs at a time.

Results: `results/<start>_<kind>[_<name>].json`. Uses only the stdlib and Docker
(Python 3.9+). The stack plumbing (`pulse_stack.py`) is shared with the
[drills](../../reliability-devops/drills/README.md).
