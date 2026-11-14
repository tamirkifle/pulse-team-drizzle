# Benchmarks

Every number the docs cite comes from this file. Each one is listed with its machine,
date, number of runs and script.

Every row is **historical**. These numbers were measured before the pipeline existed,
to make design decisions. The official numbers for the success criteria will come
from one unified bench run on the demo laptop. That is a planned task, and when it
lands its rows replace these.

The scripts are kept by the Technical Lead, not committed. This is a temporary exception to the AI-use rule that numbers come only from committed scripts. It ends when the unified bench (task REL-06) commits one script for every row. Paths are relative to the old working
folders (`pulse-decisions/`, `pulse-project/`). All tests talk only to the emulator's
documented interface (TCP 9000, HTTP 9001). None reads or imports `emulator.py`.

A row is `superseded by <id>` only when a later row measures the same quantity on the
same kind of machine. Otherwise it stays `historical`.

**IDs for new rows.** A new test row takes the ID of the task it measures plus a short
name, for example `PRC-06-lat` or `REL-02-mem`. A new machine takes its owner's first
name, for example `M-yiting`, with `-2` for a second machine. Two PRs then never pick
the same ID, so nothing is renumbered at merge. Rows and machines that already have a
number keep it.

## Machines

| id | CPU | RAM | OS | runtime | Python | emulator sha256 | notes |
|---|---|---|---|---|---|---|---|
| M1 | Apple M1 Pro, 10-core | 16 GB | macOS 15.7.1 | native | 3.14.7 | not recorded | Tamir's laptop (`Tamirs-MacBook-Pro`) |
| M2 | Apple M1 Pro (same laptop as M1) | 16 GB host; Docker VM 8 CPU, 12.6 GB | macOS + Docker Desktop (linuxkit 6.12.76) | Docker Desktop | not recorded | not recorded | The VM kernel has no high-resolution timers ([T25](#tests)) |
| M3 | Intel Xeon Platinum 8276 @ 2.20 GHz, 4 cores allocated | 8 GB | RHEL 9, kernel 5.14 | native (Slurm job on Explorer node d0010) | 3.13.5 | `7be22976…22cc` | Optional measurement resource |
| M4 | not recorded | not recorded | not recorded | not recorded | not recorded | not recorded | Runbook and baseline-probe measurements; the machine was not written down |
| M5 | Apple M4, 10-core | 16 GB host; Docker VM 10 CPU, 7.75 GB | macOS 26.5.2 + Docker Desktop (engine 29.8.2, linuxkit 7.0.14) | Docker Desktop | not recorded | `7be22976…22cc` | Aryan's laptop |
| M-yiting | Intel Core i5-12500H, 12 cores / 16 threads | 16 GB host; Docker VM 16 CPU, 7.6 GiB | Windows 11 + Docker Desktop 24.0.7 (WSL 2) | Docker Desktop | 3.12 (in containers) | `7be22976…22cc` | Yiting's laptop |
| M-tamir | Apple M1 Pro, 10-core (same laptop as M1 and M2) | 16 GB host; Docker VM 6 CPU, 5.79 GiB (6,212,349,952 bytes) | macOS 15.7.1 + Docker Desktop (engine 29.6.1, Compose 5.3.0, linuxkit 6.12.76) | Docker Desktop | 3.12 (in containers) | `7be22976…22cc` | The demo laptop ([L-measure-env](decisions/log.md)). The bench recognises it (`src/tools/bench/machines.json`); a resized Docker VM is a new machine |

## Tests

| id | measures | machine | date | runs | result | status | used by | script |
|---|---|---|---|---|---|---|---|---|
| T01 | Delivered rate at `soak-200` (nominal 200 ev/s) | M2 | 2026-10-05 | 3 | 142.8 / 143.3 / 144.9 ev/s; delivery delay p95 3.7–4.4 ms | historical | L-rate, NFR6, M1–M5 baselines | `pulse-project/assignment-2-project-plan/repo-scaffold/src/tools/emulator-probe/probe.py` |
| T02 | Events lost in one 5 s disconnect at `soak-200` | M2 | 2026-10-05 | 3 | 753 / 742 / 750 lost (3–4 per device); nothing resent after reconnect | historical | M1 baseline, ADR-0001 | same `emulator-probe/probe.py` |
| T03 | Lag of a slow client (20 ms per line) at `soak-200`, 40 s | M2 | 2026-10-05 | 1 | lag p50 16.3 s, p95 31.1 s, max 32.8 s; no seq gaps; a fast client alongside it was unaffected (p95 6.4 ms) | historical | M3 baseline, ADR-0001 | same `emulator-probe/probe.py` |
| T04 | Share of events renamed during a 15 s schema change, `soak-200`, 120 s | M1 | 2026-10-06 | 5 | 100 % of events in the rename span renamed; span 14.99–15.0 s; 158.2 ev/s (157.0–159.9); arrival delay p95 2.0–2.2 ms | historical | M2 baseline, ADR-0002 | `pulse-decisions/baseline-tests/run_test.py`, `analyze.py` |
| T05 | Emulator ceiling at 999 devices × 10 Hz in Docker | M2 | 2026-10-05 | 3 | 928.7 / 930.0 / 930.4 ev/s | superseded by T25 | — | `emulator-probe/probe.py` |
| T06 | Two clients at once | M2 | 2026-10-05 | 1 | Byte-identical lines, corrupt lines included; arrival skew p50 0.0 ms, p99 0.37 ms | historical | ADR-0006 | `emulator-probe/probe.py` |
| T07 | Run start and restarts | M2 | 2026-10-05 | 1 | 27 events emitted before the first client connected; `/profile` and a restart reset `seq` to 1; a seeded restart (`--seed 42`) replays identical values for the same (device, seq) | historical | ADR-0002 | `emulator-probe/probe.py` |
| T08 | `combined` detection with simple rules, `soak-200`, 40 s | M2 | 2026-10-05 | 3 | Malformed 4/4, 3/3, 0/0; out-of-range 2/2, 3/3, 6/6; late 8/8 ×3 (arriving ≈4.0 s late, max 4,020 ms); dropout ranges matched; schema variants 1,447 of 5,806 (and 1,412 / 1,418) | historical | ADR-0002 | `emulator-probe/reconcile.py` |
| T09 | Reconciliation of one `combined` run | M4 | 2026-10-05 | 1 | 50 missing seq = 27 dropout + 5 malformed + 18 late, exact; untrustworthy share 29.7 % of the stream, of which only 3.4 % looked like loss | historical | M1, ADR-0002 | not located (from the runbook's measured facts) |
| T10 | Clean run at `soak-200`, 120 s | M3 | 2026-10-06 | 5 | 184.7 ev/s (183.5–185.6); arrival delay p50 1.0 ms, p95 1.4 ms; 0 missing seq | historical | NFR6 | `pulse-decisions/baseline-tests/run_test.py` (Slurm `job.sh`) |
| T11 | Events lost in one 5 s disconnect at `soak-200` | M3 | 2026-10-06 | 5 | 935 lost (187/s), across all 200 devices; nothing resent | historical | M1, ADR-0001 | same |
| T12 | Slow reader (20 ms per line) at `soak-200`, 120 s | M3 | 2026-10-06 | 5 | Reads 49 ev/s; lag p95 84 s, max 88.5 s; 16,766 unread at 120 s; 0 missing seq among the lines read | historical | ADR-0001 | same |
| T13 | 15 s schema change at `soak-200` | M3 | 2026-10-06 | 5 | Renamed span exactly 15.0 s, 2,780–2,782 events, 100 % of events in the span renamed (both fields), 0 outside it. This corrects `summary.md`, which measured to the `schema_reverted` entry (15.7 s, 95.6 %). | historical | ADR-0002, L-failures | same, recomputed from raw files on Oct 11 |
| T14 | `corrupt` defaults (5, mixed) | M3 | 2026-10-06 | 5 | 5 injected = 2–3 malformed + 2–3 out-of-range, all matched to the control record; 0.023 % of the run | historical | M2 | same |
| T15 | `late` defaults (10 events, 5 s) | M3 | 2026-10-06 | 5 | 10 held back; arrive 5.0–7.72 s late; 2–5 arrive out of order | historical | ADR-0002 (10 s bound) | same |
| T16 | `dropout` defaults (10 s) | M3 | 2026-10-06 | 5 | Measured silence 11.45–14.04 s; the seq gap (9–10) matches the control record | historical | ADR-0002 | same |
| T17 | Events emitted before anyone connects | M3 | 2026-10-06 | 1 | `/status` at 0.9 s uptime: `events_emitted` 166, `connected_clients` 0 | historical | ADR-0002 (warm-up) | same (reconnect run 2) |
| T18 | Naive reader, clean, `soak-200`, 60 s | M4 | 2026-10-06 | 1 | 159.0 ev/s; lag p95 1 ms; 0 missing | historical | — | `src/tools/baseline-probe/baseline_probe.py` (in the repo) |
| T19 | Naive reader, 5 s disconnect at 15 s, `soak-200` | M4 | 2026-10-06 | 1 | 798 events lost by seq gap | historical | M1 | same |
| T20 | Naive reader, schema change, `soak-200`, 45 s | M4 | 2026-10-06 | 1 | 2,361 of 7,102 events (33.24 %) had renamed fields | historical | M2 | same |
| T21 | Naive reader, slow (50 ms per line), `soak-200`, 75 s | M4 | 2026-10-06 | 1 | Reads 110.0 ev/s; lag p50 11.5 s, p95 22.0 s, max 23.2 s | historical | M3 | same |
| T22 | Naive reader, corrupt, `soak-200`, 30 s | M4 | 2026-10-06 | 1 | 9 malformed + 11 out-of-range of 4,800 (0.42 %); 9 seq missing | historical | M2 | same |
| T23 | One run with each failure injected, `soak-200`, seed 7, 95 s | M1 | 2026-10-09 | 1 | 153.6 ev/s (per second min 114, p50 155, max 162); line size mean 203.6 B (37–208); in-order delay p95 2 ms, max 50 ms; 10 late events arrived 5,001–5,006 ms late; dropout of `pulse-dev-003` = 8 seq missing; 2,325 renamed over 14.997 s; 3 malformed + 2 out-of-range | historical | ADR-0002, ADR-0003 | `pulse-project/design-study-run/capture.py`, `analyze.py` |
| T24 | Emulator ceiling, one process, one fast reader | M1 | 2026-10-10 | 1 per level | Nominal → delivered: 200 → 158; 1k → 696; 5k → 3,600; 10k → 6,901; 20k → 12,449; 50k → 24,473; 100k → 32,792 (saturating) | historical | ADR-0001, ADR-0008 | `pulse-decisions/scale-explorer/bench/probe_emulator.py` |
| T25 | Emulator ceiling inside Docker Desktop | M2 | 2026-10-10 | 1 per setting | ≈880 ev/s at every CPU limit (0.5 / 1 / 2) and container to container. `time.sleep(10 µs)` takes ≈1,057 µs in the VM (14 µs native); the VM kernel lacks `CONFIG_HIGH_RES_TIMERS` | historical | ADR-0008 | `scale-explorer/bench/dockerprobe.py`, `reader.py`, `sleepfloor.py`, `docker_timer_diag.py` |
| T26 | Docker scale-out, 999 devices × 10 Hz per container, one reader each | M2 | 2026-10-11 | 1 per level | 1 → 822; 4 → 3,631; 8 → 7,633; 16 → 15,610 ev/s total (linear) | historical | ADR-0008 | `scale-explorer/bench/dscale.py` |
| T27 | CPU cost per event in CPython, one core | M1 | 2026-10-10 | 1 | 193 B per event; `json.loads` 2.5 µs; plus validation and seq check 3.3 µs (≈300k ev/s per core); plus re-serialise 4.3 µs | historical | ADR-0004 | `scale-explorer/bench/parsebench.py` |
| T28 | Extra readers at nominal 1M ev/s | M1 | 2026-10-11 | 1 per level | 1 reader ≈32–37k; 2 → 22k; 4 → 13.9k; 8 → 8.1k ev/s each; every reader gets the full stream | historical | ADR-0006 | `scale-explorer/bench/xprobe.py` |
| T29 | Second reader at nominal 1M ev/s | M3 | 2026-10-11 | 1 | 12.1k → 11.7k (−3 %) | historical | ADR-0006 | `scale-explorer/bench/xprobe.py` via `bench/explorer/job_containers.sh` |
| T30 | Time to silent eviction under a full stall | M1 | 2026-10-11 | 1 per rate | 154 ev/s (`soak-200`) → 84.3 s (13,491 held); 713 → 18.8 s; 3,621 → 3.6 s (13,119 held). Socket stays open; 0 bytes afterwards | historical | ADR-0001 | `scale-explorer/bench/stall_slack.py` |
| T31 | Time to silent eviction under a full stall | M3 | 2026-10-11 | 1 per rate | 186 ev/s (`soak-200`) → 177.8 s (33,135 held); 781 → 43.0 s; ≈2.9–3.0k → 11.3 s | historical | ADR-0001 | same |
| T32 | Time to silent eviction under a full stall | M2 | 2026-10-11 | 1 per rate | 803 → 41.4 s (34,154 held); 413 → 86.3 s; 141 (`soak-200`) → not within 240 s (≈260 s estimated) | historical | ADR-0001 | same |
| T33 | Two readers, one stalled | M1 | 2026-10-11 | 1 | The stalled reader was evicted after 21.0 s; the other stayed at ≈630 ev/s with 0 seq gaps in 19,043 events | historical | ADR-0001 | `scale-explorer/bench/zero_profile.py` |
| T34 | Emulator ceiling, one reader | M3 | 2026-10-11 | 1 per level | 200 → 186–187; 1k → 849; 10k → 4.2–4.3k; 1M → 12.1k native; 12.2k in Podman/Apptainer; 11.2k in Podman with published ports | historical | — | `scale-explorer/bench/probe_emulator.py` via `bench/explorer/job_containers.sh` |
| T35 | Parking at zero devices | M1 | 2026-10-11 | 1 | `POST /profile {"device_count": 0}` stops output but uses 0.88 CPU core; a later `soak-200` starts every device at seq 1; a profile change takes effect only after the current pass | historical | ADR-0002 | `scale-explorer/bench/zero_profile.py` |
| T36 | Cost of polling `GET /status` at nominal 1M ev/s | M1 | 2026-10-12 | 6 rounds | 1 / 5 / 10 Hz polling: no effect above ±10 % block noise; `/status` latency median 0.75–1.0 ms, p95 3.8–7.6 ms | historical | ADR-0001 (1 Hz watchdog) | `scale-explorer/bench/status_cost.py` |
| T37 | `combined` defaults, `soak-200`, 120 s, seeds 7–9 | M1 | 2026-10-12 | 3 | Every missing seq explained (13 / 13 / 14, 0 unexplained); malformed lines all contain the device id as text; 8 of 8 late arrive 4.0–4.01 s late; events in the rename span without the rename = exactly the late and out-of-range events | historical | ADR-0002, L-keys | `scale-explorer/bench/combined_test.py` |
| T38 | Separate injects, `normal-10` | M1 | 2026-10-12 | 1 | `schema_reverted` logged ≈0.9 s after the last renamed event; `active_failures` never clears for `late` or `corrupt`; `late_buffered` and `silenced_devices` are accurate | historical | ADR-0002 | `scale-explorer/bench/separate_injects.py` |
| T39 | 100 corrupt + 100 late + a 30 s dropout at once, `normal-10` | M1 | 2026-10-12 | 1 | Spread over ≈56 s and ≈41 s; no event both late and corrupt; 104 missing = 53 dropout + 51 malformed, 0 unexplained; a 30.5 s dropout took 53 seqs (not window × rate) | historical | ADR-0002 | `scale-explorer/bench/overload_injects.py` |
| T40 | Emulator footprint and rate in Docker | M4 | 2026-10-09 | 1 | `soak-200` 144 ev/s in Docker, 159 native; 2,000 devices → 1,408 ev/s at 8.5 % CPU; emulator 17 MB RAM, 2.6 % CPU at 200 devices; image 153 MB; Docker Desktop allocation 3.83 GB on an 8 GB laptop | historical | ADR-0008 | not located (from the runbook's measured facts) |
| T41 | Core stack memory at idle, `normal-10` | M4 | 2026-10-14 | 1 | Kafka 431 MB, emulator 16 MB, connector 14 MB; total 461 MB | historical | ADR-0005, ADR-0008 | `make mem` (in the repo) |
| T42 | Full core stack memory (REL-02 skeleton), `normal-10` | M5 | 2026-10-16 | 1 | Idle: Kafka 466 MB, Flink JobManager 327 MB, TaskManager 291 MB, Grafana 91 MB, TimescaleDB 89 MB, emulator 25 MB, Prometheus 23 MB, connector 22 MB; total ≈1.3 GB. With the T09 PyFlink spike job running on `raw-events`: TaskManager 593 MB, JobManager 305 MB. Under the 3.5 GB trigger. | historical | ADR-0008 | `make mem` (in the repo) |
| T43 | Flink memory under a PyFlink job (T09 spike on `raw-events`), peaks sampled from the containers' cgroups | M5 | 2026-10-19 | 1 per setting | **Limit = `process.size`** (JM 512 MB, TM 1 GB, job submitted inside the JM): JM 427 MB process memory during the submit, limit hit 3,290 times; TM 797 MB, limit hit 270 times. **After** (JM 768 MB, TM 1.25 GB, submit from `flink-client`): JM 505 MB (Java alone 521 MB RSS, past its 512 MB budget), TM 934 MB (Java + Python worker), client 215 MB; 0 limit hits, 0 OOM kills. T42's `docker stats` snapshot missed these peaks. **Re-measured 2026-10-20** on the 2.49 GB two-stage image: the JM's Java process warms up over its first jobs, then settles at 609–623 MB RSS across 7 submit/cancel cycles (no leak), so its limit is now 896 MB; TM peak 818 MB, 0 limit hits. | historical | ADR-0008 | cgroup `memory.stat` / `memory.events`, sampled with `docker exec` |
| PRC-06-lat | Flink vs Spark, per-minute aggregation per device (1-min windows, 10 s bound): result delay, CPU, correctness. Recorded `soak-200` replay (54,429 events, 180 late, replayed twice), read by both engines at once; 2 CPU / 2 GB per engine; Flink 1.20 with 10 s checkpoints (default exactly-once alignment) and an at-least-once sink, Spark checkpointing every micro-batch; JVM-only jobs (no Python per event); standalone Kafka, not `valid-events` | M-yiting | 2026-10-20 | 3 | Delay p95 Flink 11.09 / 10.86 / 10.95 s, Spark 13.01 / 12.81 / 12.79 s (median above the 10 s bound: 0.95 vs 2.81 s; 10 window closings per run, so p95 sits in the worst minute); worker CPU 17 % vs 99 % of a core; peak memory ≈1.1 GB (TaskManager + JobManager) vs ≈1.3 GB; all 7 output fields identical in all 3 runs (1,800 compared rows per run). An earlier run on 2026-10-16 (Flink 1.18, no Flink checkpoints, 4 runs) gave 0.81 vs 2.83 s and 17 % vs 104 %, with one Spark stall in run 4; kept in `results/2026-10-16_flink1.18_no-checkpoint/` | historical | ADR-0006, PRC-06 | `src/processing/engine-comparison/run_all.sh latency` (in the repo) |
| PRC-06-tput | Same slice, throughput on 3 M preloaded synthetic events (1,000 devices × 3,000 s, ≈1 % late); same versions and checkpointing as PRC-06-lat | M-yiting | 2026-10-20 | 3 | Flink 140,443 / 145,831 / 147,352 ev/s; Spark 83,162 / 79,175 / 82,669 ev/s (`maxOffsetsPerTrigger` 200,000). Neither worker used both of its cores. Earlier run on 2026-10-16 (Flink 1.18, no Flink checkpoints, 3 runs each): Flink 151,265 / 153,342 / 151,857, Spark 86,599 / 79,051 / 84,393 ev/s | historical | ADR-0006, PRC-06 | `src/processing/engine-comparison/run_all.sh tput` (in the repo) |
| REL-03-mem | Full core stack with the REL-03 targets (kafka-exporter, Flink Prometheus reporter) and the PRC-02 thin-slice job on `valid-events`, `normal-10`; TaskManager peak from its cgroup (`memory.peak`, `memory.events`) over 3 min on a fresh TaskManager | M5 | 2026-10-30 | 1 | kafka-exporter 12 MB; whole stack ≈2.66 GB (`make mem`), under the 3.5 GB trigger. TaskManager peak 1,134 MB of its 1,280 MB limit (Java 716 MB, the job's Python worker 372 MB), 0 limit hits, 0 OOM kills. A job stuck in a restart loop (missing table) hit the limit 48 times, with no OOM kill | historical | ADR-0008, REL-03 | `make mem`; cgroup files read with `docker exec` |
| PRC-03-late | Are injected late events flagged? `late` with `count: 10` during `soak-200`, full stack (emulator, connector, validator, PRC-03 thin-slice job). "Behind" = the device's newest `ts` among events ingested before the late one, minus its own `ts` (what `is_late` compares with 10 s). Each run started with `POST /profile` and the connector restarted with its own `RUN_ID` (the connector has no run switch yet) | M-yiting | 2026-11-01 | 3 + 1 | **`delay_s: 15`:** 10 of 10 stored, `is_late`, and a `late` row in all 3 runs; behind 13.92–13.97 / 13.96–14.00 / 13.93–15.00 s. Each also got `gap_pending` and `gap_closed` (missing past the 10 s wait, then arrived). **`delay_s: 5`** (default): 10 of 10 stored, none flagged, behind 4.22–4.27 s, no `quality_events` rows. No other `quality_events` rows and 0 duplicate `telemetry` rows in any of the 4 runs | historical | ADR-0002, PRC-03 | `src/processing/tools/late_check.py` (in the repo) |
| REL-04-F1 | F1 bad-data burst: `corrupt` 50 `mixed` plus a 15 s `schema-change`, `soak-200`, full stack with the thin-slice job. Each run is a fresh run (`POST /reset`, `pulsectl run start`), 30 s warm-up. Detection = inject → the *DLQ by reason (this run)* query returns a row, polled every 1 s (the panel refreshes every 5 s). Recovery = the runbook steps, scripted: the renames added to `aliases.json`, a wait until the validator sees it, `pulsectl dlq replay --run <run> --reason missing_field`; timed from the burst's first `dlq_at` to the `stored_at` of the last replayed row, with no operator delay | M-tamir | 2026-11-08 | 3 | **Detected** in 1.3 / 1.3 / 1.3 s. **50 / 50** corrupt events in the DLQ in every run, matched to the control record by device and `seq_replaced` (26/26/28 `malformed_json`, 24/24/22 `out_of_range`); 2,411 / 2,444 / 2,441 renamed events as `missing_field`; burst 14.4 s from first to last `dlq_at`. 1,115 / 1,125 / 1,148 rows still stored during the burst, 0 disconnects. The live view went 15.0 / 14.7 / 15.0 s stale and was fresh again 0.9 / 0.6 / 1.0 s after `schema_reverted`. **Recovered:** every renamed row stored with `origin = dlq_replay` (2,411 / 2,444 / 2,441; O8 by its definition, reconciliation is not built yet), 30.8 / 30.4 / 31.2 s after the first `dlq_at`; the steps took 9.7 / 9.4 / 10.0 s. 0 corrupt rows replayed; they stay in the DLQ. Earlier run on 2026-11-04 (another laptop, recovery not timed before ING-06): detected in 1.2 s, 50 / 50 in the DLQ The 2026-11-08 runs are from this laptop (the result files' host); its Docker VM size was not recorded then. | historical | M4, REL-04 | `make f1` (`src/reliability-devops/drills/drill.py`; `results/2026-11-08T0340_f1.json`, earlier `results/2026-11-04T2350_f1.json`) |
| REL-04-F2 | F2 component stop: `docker compose kill flink-taskmanager` mid-run, `soak-200`, same setup as REL-04-F1. Recovery step `docker compose start flink-taskmanager`, run once the lag panel has risen | M-tamir | 2026-11-08 | 3 | **Detected:** live view stale (Freshness > 5 s) after 5.1 / 5.2 / 5.1 s; health-view lag panel for `prc-02-thin-slice` past 2 × rate × 10 s + 100 after 41.9 / 49.2 / 49.0 s. Flink marked the job `RESTARTING` after 38.8–47.0 s. Docker does not restart a killed container (`unless-stopped` treats a kill as a manual stop). **Recovered:** live view fresh 32.4 / 64.1 / 80.7 s after the restart (74.2 / 113.3 / 129.7 s after the kill); lag back under the bound 40.6–89.1 s after the restart. **0 seqs missing and 0 stored twice** over 200 devices in each run (from 100 seqs before the kill to the end of the run), 0 `duplicate` quality rows. Earlier run on 2026-11-04 (another laptop): detected after 45.4 / 50.4 / 55.0 s, fresh 78.1 / 67.2 / 60.7 s after the restart, 0 missing, 0 twice The 2026-11-08 runs are from this laptop (the result files' host); its Docker VM size was not recorded then. | historical | M4, REL-04 | `make f2` (`src/reliability-devops/drills/drill.py`; `results/2026-11-08T0343_f2.json`, earlier `results/2026-11-05T0007_f2.json`) |
| REL-06-soak | A clean 30-min `soak-200` on the full core stack, from empty volumes, in a compose project of its own, with no tools or Spark. Delay by stage in SQL over `telemetry` with the metrics contract's formulas (replays and `sample` left out); throughput = stored rows over the window; `docker stats` every 10 s; cgroup `memory.peak` and `memory.events` at the end | M-tamir | 2026-11-14 | 1 | **Throughput** 167.1 ev/s stored: 300,927 rows from 200 devices in 1,801 s. **Delay** p50 / p95 / p99 / max, in seconds: ingest 0.000 / 0.001 / 0.001 / 0.019; validate 0.006 / 0.007 / 0.008 / 0.040; store 0.279 / 0.404 / 0.447 / 0.690; end to end 0.285 / 0.410 / 0.454 / 0.698. So M3 is 0.41 s plus the live view's refresh (≤ 1 s), and the store stage (Kafka `valid-events`, Flink and the JDBC write) is 98.5 % of the p95. **Memory:** the whole stack at most 2,603.5 MiB at once (target 3,584 MiB); cgroup peaks TaskManager 1,096 of 1,280 MiB, Kafka 928 of 1,024, JobManager 598 of 896, TimescaleDB 474 of 512 (page cache included); 0 limit hits, 0 OOM kills. **CPU** mean: TaskManager 40.8 %, Kafka 21.3 %, validator 5.5 %, TimescaleDB 4.2 %, connector 3.1 % | historical | M3, NFR1, NFR6, ADR-0008 | `make bench ARGS="soak --fresh --name clean"` (`src/tools/bench/bench.py`; `results/2026-11-14T1031_soak_clean.json`) |
| REL-07-base | M7 steps 1 and 2 ([profiling method](test-plan.md#profiling-method)): a 30-min `soak-200` like REL-06-soak, with `docker-compose.profiling.yml` (TimescaleDB loads `pg_stat_statements`), py-spy for 60 s in the middle of the window on every Python process of the connector, validator, ingest sink and TaskManager (100 Hz, non-blocking), and each Flink task's busy, backpressured and idle time averaged over the window | M-tamir | 2026-11-14 | 1 | **Delay** p50 / p95 / p99 / max, in seconds: ingest 0.000 / 0.001 / 0.001 / 0.023; validate 0.006 / 0.007 / 0.008 / 0.061; store 0.285 / 0.406 / 0.445 / 0.557; end to end 0.291 / 0.413 / 0.451 / 0.558; 167.2 ev/s (301,105 rows). The same as REL-06-soak (p95 0.410 s), so `pg_stat_statements` costs nothing visible. **The store stage is 98 % of the p95 and is waiting, not working.** Flink: the keyed process with its three JDBC sinks is busy 363 ms/s and the source with the parse 122 ms/s, backpressured 0 ms/s in both. The database: 45.7 s of statement time over 1,801 s, about 0.15 ms per event (`telemetry` INSERT 303,663 calls, 0.13 ms each; one statement per row, the JDBC batch is not rewritten). py-spy: 5.2 % of the PyFlink worker's thread samples are in `process_bundle` (our code); the rest are gRPC's `channel_spin` and thread waits. The connector, validator and ingest sink are mostly idle (112–117 samples of 6,000 at most). The timers on the store path add up to about the p95: a 50 ms PyFlink bundle before and after the keyBy, Flink's 100 ms network buffer timeout, and the sinks' 200 ms time flush (`FLUSH_MS`). Memory and CPU as in REL-06-soak | historical | M7 | `make bench ARGS="soak --fresh --profile-tools --name baseline"` with `COMPOSE_FILE=docker-compose.yml:docker-compose.profiling.yml` (`results/2026-11-14T1111_soak_baseline.json`, py-spy stacks in `…_py-spy/`) |

## The unified bench (REL-06)

`make bench` ([`src/tools/bench/`](../src/tools/bench/README.md)) measures from the
running stack and writes one result file per run, with the machine block read from
the machine itself (CPU, RAM, OS, the Docker VM's CPUs and memory, the engine, the
git sha, the emulator's sha256). A machine that is not in
`src/tools/bench/machines.json` stops the run, so a result can't be filed under the
wrong machine. The drills (`make f1`, `make f2`) record the same block.

**A row the docs cite** ([L-measure-env](decisions/log.md),
[L-demo-laptop](decisions/log.md)):

- Comes from the demo laptop, M-tamir, with the Docker VM it has in the Machines table.
- Is a 30-min `soak-200` on the full core stack, in a compose project of its own
  (`COMPOSE_PROJECT_NAME=pulse-bench`), started fresh (`--fresh`: empty volumes, so
  the database size and the Kafka backlog are the same in every run).
- Has no tools profile and no Spark running, and nothing else heavy on the laptop.

Runs on other laptops get rows of their own, with their own machine id.

**What the success criteria cite, and what re-measures it:**

| criterion | number | row today | re-measured by | status |
|---|---|---|---|---|
| M1 / NFR2 | 0 unexplained in 30 min | none | the reconciliation job (PRC-05) over a `bench soak` run | after PRC-05 |
| M1 baseline | ≈750 lost in one 5 s reconnect | T02, T11, T19 | `baseline-probe --disconnect-at` | planned (signed-off baseline; a new row adds to it) |
| M2 / NFR3 | 100 % of invalid events in the DLQ | REL-04-F1 | `make f1` | re-run with the machine block planned |
| M2 baseline | 100 % of a 15 s schema change unusable | T04, T13, T20 | `baseline-probe` | planned (signed-off baseline) |
| M3 / NFR1 | p95 end-to-end ≤ 5 s | REL-06-soak | `bench soak` | measured |
| M3 baseline | 31 s behind | T03, T21 | `baseline-probe --slow-reader` | planned (signed-off baseline) |
| M4 / NFR4 | 2 of 2 detected in ≤ 2 min, recovered | REL-04-F1, REL-04-F2 | `make f1`, `make f2` | re-run with the machine block planned |
| M5 / NFR5 | setup ≤ 30 min | X-05 (#41) | timed by hand | measured (not a bench row) |
| M6 | engine comparison | PRC-06-lat, PRC-06-tput | `src/processing/engine-comparison/` | PRC-06 |
| M7 | before and after | REL-07-base (steps 1 and 2) | `bench soak --fresh`, 3 runs each | REL-07 |
| NFR6 | ≈143 ev/s at `soak-200` | T01, REL-06-soak | `bench soak` (`events_per_s`) | measured |
| ADR-0008 | stack under 3.5 GB | REL-03-mem, REL-06-soak | `bench soak`, `bench mem` | measured |

The other historical rows describe the emulator (its ceilings, its timing, its
injects). They are evidence for design decisions, not success criteria, and stay
as they are.

## Planned re-measurements

These are tracked as [tasks](plan/tasks.md) on the board:

- REL-06: the rows marked *planned* in the table above, on the demo laptop.
- STO-06: a naive scan of `telemetry` against the `device_state` latest-state table
  ([ADR-0003](decisions/adr/0003-storage-and-freshness.md)).
