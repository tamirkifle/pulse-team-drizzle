# Tools

Operator and test harnesses. **None of this is part of the delivered pipeline.**

| Tool | Purpose |
|---|---|
| `pulse-console/` | Web UI: drive the emulator, watch detection live |
| `loss-monitor/` | Terminal detector + the 60-second review demo |
| `baseline-probe/` | The "before" numbers for Section 9 |
| `bench/` | `make bench`: the unified bench for the benchmarks rows the docs cite (REL-06) |

The first three speak only the documented interface (TCP 9000, HTTP 9001). The bench
reads the running stack (the emulator's HTTP API, TimescaleDB, Prometheus, Flink and
Docker). None reads `emulator.py`.

## On the duplication

Each tool keeps its own copy of the field bounds, because each has to run
standalone: the console ships into a container with two files, the probe runs on
a bare machine. Sharing a module would couple them for little gain.

What is **not** acceptable is those copies drifting from `schema.json`, which the
Oct 12 call made the source of truth. `tests/contract/test_tools_agree_with_schema.py`
enforces that: change a bound in the schema and every stale copy fails in CI.
Verified by mutation - flipping one bound makes the test fail as intended.
