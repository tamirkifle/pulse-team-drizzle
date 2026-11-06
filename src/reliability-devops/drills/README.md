# Failure drills (REL-04)

`make f1` and `make f2` run the two agreed failures
([test plan](../../../docs/test-plan.md#failure-scenarios)) 3 times each and time
detection and recovery. The recovery steps they follow are in the
[runbook](../../../docs/runbook.md#failure-drills-f1-and-f2).

```bash
make up
make f1                          # bad-data burst, 3 runs on soak-200
make f2                          # Flink TaskManager killed, 3 runs on soak-200
make f2 RUNS=1 PROFILE=normal-10 # a quick check
```

| | F1: bad-data burst | F2: component stop |
|---|---|---|
| **Inject** | `corrupt` 50 `mixed`, then `schema-change` 15 s | `docker compose kill flink-taskmanager` |
| **Detected** | Inject → the *DLQ by reason (this run)* query returns a row | Kill → live-view *Freshness* > 5 s, and kill → the *Consumer lag* panel for `prc-02-thin-slice` past two checkpoints' worth of events at the ingest rate (2 × rate × 10 s + 100). `detect_s` is the later one |
| **Recovery step** | `pulsectl dlq replay` (ING-06), if it exists | `docker compose start flink-taskmanager`, once both signals show |
| **Recovery time** | First `dlq_at` of the burst → `stored_at` of the last replayed row | The step → the job `RUNNING` and the live view fresh (`recovery_s`); kill → fresh (`outage_s`) |
| **Checked** | Every corrupt event in the control record has a DLQ row (matched by device and `seq_replaced`; a malformed line by its device); rows are still stored during the burst; the live view is fresh again after the rename reverts | No seq missing and none stored twice, per device, from 100 seqs before the kill to the end of the run; no `duplicate` quality rows |

Each run starts clean: `POST /reset`, a new run (`pulsectl run start`), a 30 s warm-up,
a fresh live view, and the Flink group's lag back under that bound, so one run's
catch-up never leaks into the next run's numbers. Detection is polled once a second against the same queries the
dashboards use. Grafana refreshes the health view every 5 s, so on screen a signal can
show up to 5 s after the time recorded here.

Results: `results/<start>_<scenario>.json`, one entry per run plus min/median/max.
The numbers are copied into [benchmarks](../../../docs/benchmarks.md#tests) as
`REL-04-F1` and `REL-04-F2`. The script needs only Python 3.9+ and Docker.
