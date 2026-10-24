# AI Use Log

Every use of an AI tool on this project is recorded here.

## Policy

1. AI tools may draft text, code, tests and diagrams. They may never be the only check on anything.
2. Before AI-assisted work is merged or submitted, a person must:
   - **(a)** read every line
   - **(b)** run it and its tests locally
   - **(c)** get it reviewed in a PR by someone who did not write it. If it
     changes a contract, the consuming pod also reviews it.
   - **(d)** log it below
3. No number produced by an AI appears in a document unless a committed script reproduces it.
4. No secrets, credentials or partner-confidential material go into an AI tool.
5. A person opens and checks every citation an AI suggests before it is used.

## How to log

Write one row per session or per PR.

- **Write the row once,** in the PR it covers, after steps (a) and (b). The PR's approving review is step (c). Don't add "pending" rows or update a row later.
- **Human verification** says who checked what, and how.
- **Outcome** is one of: accepted, modified, rejected.

| Date | Member | Tool | Purpose | Human verification | Outcome |
|---|---|---|---|---|---|
| 2026-10-15/16 | Tamir Yirga | Claude Code (Claude Opus 5.5) | Consolidate the team's knowledge into `docs/`: requirements, ADRs, the decision log, contracts, benchmarks, the test plan and the task plan | Tamir read and validated the docs. A docs linter checks links, statuses, field names and owners. About 40 numbers were spot-checked against the archived source files. An independent AI review of the branch ran, and its Critical and Important findings were fixed. Each pod's review of its contracts happens under X-02 (contracts v1). | Accepted |
| 2026-10-16 | Chih-Liang Wang | Claude Code (Opus) | ING-02: rewrite the placeholder connector against the raw-events and ingest-ledger contracts, plus unit tests | Full suite green (91 passed: 85 unit/contract + 6 smoke). Read the headers off `raw-events` with `print.headers=true` and checked each name against `docs/contracts/raw-events.md`; confirmed the first two ledger records and the `connector_stopped` tally; injected 50 mixed corrupt events and confirmed the garbage line keys to its device and reaches Kafka byte-exact. | Accepted (merged in #3). Headers go on Kafka message headers, never in the value, so `schema.json` stays satisfied. |
| 2026-10-16 | Tamir Yirga | Claude Code (Claude Opus 5.5) | Draft the GitHub Project guide (`docs/plan/github-project.md`) and create the board issues from `docs/plan/tasks.md` | Tamir read and validated the guide and the board on GitHub. The docs linter passes. | Accepted |
| 2026-10-18 | Tamir Yirga | Claude Code (Claude Opus 5.5) | Board "blocked by" links and saved views; slim `tasks.md` and `milestones.md` to rules, pods and dates | Tamir chose the real blocks, made the views and checked them on the board, and read the doc diffs. The docs linter passes. | Accepted |
| 2026-10-19 | Richa Padhariya | Claude (claude.ai, Claude Opus 5.5) | STO-01: draft the TimescaleDB init SQL (8 tables, hypertables, `telemetry_1m` continuous aggregate, retention, indexes) from `docs/contracts/database.md`, plus a smoke check | Richa read every line against the database contract and ran the init files on a clean `timescale/timescaledb:2.17.2-pg16` container: all three applied with no errors and all 8 relations were created. `checks/smoke.sql` passed: a replayed event creates no duplicate, a late event does not overwrite `device_state`, the four contract queries return the expected rows, and the sample rows roll back. | Accepted |
| 2026-10-20 | Tamir Yirga | Claude Code (Claude Opus 5.5) | Rule for benchmark IDs (task-scoped test rows and owner-named machines) in `docs/benchmarks.md` | Tamir read the diff. The docs linter passes; its new duplicate-ID check was tested with injected duplicate and unknown IDs. | Accepted |
| 2026-10-21 | Richa Padhariya | Claude (claude.ai, Claude Opus 5.5) | X-02 (#38) for Storage & Serving: settle the open questions in the database and dashboards contracts, bump both to v1, and add decision-log row L-db-v1 | Richa chose each answer, read the full diff, and checked it against the STO-01 init SQL, which was tested on a clean TimescaleDB container. The edit script changes nothing unless every expected line is found exactly once. | Accepted |
| 2026-10-16/20 | Yiting Chen | Claude Code (Claude Opus 5.5) | PRC-06 spike: engine-comparison harness, Flink SQL and PySpark jobs, results, benchmark rows PRC-06-lat and PRC-06-tput, ADR-0006 evidence line | Read and validated the harness, results and docs. Re-ran the full benchmark on Oct 20 (3 latency + 3 throughput runs): 0 mismatching rows between engines. `summarize.py` regenerates the RESULTS.md tables unchanged. | Modified: default exactly-once checkpoint alignment, as in the pipeline |
| 2026-10-18/22 | Yiting Chen | Claude Code (Claude Opus 5.5) | PRC-01 Flink spike: PyFlink job that prints parsed `valid-events`, the contract-example producer, and unit tests for the parser | Read the job, the parser, the producer and the unit tests line by line. Before #49 merged, ran it on a temporary Flink overlay: sent the contract example and saw it printed as `PARSED`, and saw a value with the wrong fields printed as `UNPARSED`. After #49 merged, re-ran it on the team stack (`docker compose up`, then `make flink-run`'s command from `flink-client`): the 3 contract examples printed as `PARSED`, with no import error, and a value with the wrong fields printed as `UNPARSED` while the job kept running. The 93 unit/contract tests pass (run by Claude Code in `python:3.12-slim`). | Modified: added docstrings and comments while reading |
| 2026-10-24 | Richa Padhariya | Claude (claude.ai, Claude Opus 5.5) | STO-02 (#23) Grafana provisioning (TimescaleDB and Prometheus data sources, dashboard provider) and the live view (#24) per the dashboards contract, plus a sample `device_state` check | Richa read every file against the dashboards and database contracts and ran it on the team stack (`docker compose up -d timescaledb prometheus grafana`): both data sources and the Pulse folder load with no manual step, and with the sample rows the live view showed 4 active, 1 silent (above 5 s) and freshness 1.4 s. Sample rows removed after the check. | Accepted |
| 2026-10-24 | Richa Padhariya | Claude (claude.ai, Claude Opus 5.5) | #25 history dashboard (heart rate over a run by device and by activity, with run, device and activity filters) per the dashboards and database contracts, plus a sample-run check | Richa read the dashboard JSON and the check against the contracts and ran them on the team stack: with a 30-minute sample run (3 devices, 5,400 readings), `telemetry_1m` held 111 rows, and the dashboard showed per-device and per-activity heart rate, with averages rest 78, walk 113, run 151. Sample rows removed after the check. | Accepted |
| 2026-10-24 | Richa Padhariya | Claude (claude.ai, Claude Opus 5.5) | #28 README Quickstart: fresh clone to the live view, with troubleshooting from problems the team hit | Richa read the Quickstart and followed it on her laptop: `make preflight` showed all ports free, `make up` built and started the stack (about 3 min), every long-running service was healthy, and the live view showed the sample devices (4 active, 1 silent). Adjusted the time estimate and added the "Grafana still starting" note from that run. | Modified |
