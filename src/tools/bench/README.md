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
