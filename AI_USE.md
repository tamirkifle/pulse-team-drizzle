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
| 2026-10-22/23 | Tamir Yirga | Claude Code (Claude Opus 5.5) | Rename the DLQ sink to the ingest sink and draw its `ingest-ledger` input (docs, diagrams, seams, schema comments) | Tamir read the diff and the rendered architecture diagram. No "DLQ sink" mention is left on the branch. | Accepted |
| 2026-10-22/26 | Yiting Chen | Claude Code (Claude Opus 5.5) | PRC-09 Plan B readiness: the ADR-0002 late and gap rule written once (`adr0002.py`), a PySpark `applyInPandasWithState` job and a PyFlink `KeyedProcessFunction` job that call it, the sample builder and checker, unit tests for the rule, and the results note for the Oct 23 Plan B decision | Read every file line by line. Ran `./run.sh flink` and `./run.sh spark none`: both print `RESULT: PASS`. Ran `./run.sh spark event`: `RESULT: FAIL` with 128 of 129 events out and seq 1115 dropped, as the note says. The 9 unit tests for the rule and the unit/contract suite (94 pass; `test_valid_event.py` not run in its environment) were run by Claude Code. | Modified: `run.sh` prints that `spark event` is expected to fail; the README says the folder is spike code and the database mapping is PRC-02's. An output shaped to the database contract was tried and dropped, since that mapping belongs in PRC-02's sink |
