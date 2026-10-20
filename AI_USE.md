# AI Use Log

Every use of an AI tool on this project is recorded here.

## Policy

1. AI tools may draft text, code, tests and diagrams. They may never be the only check on anything.
2. Before AI-assisted work is merged or submitted, a person must:
   - **(a)** read every line
   - **(b)** run it and its tests locally
   - **(c)** get it reviewed in a PR by a member of another pod
   - **(d)** log it below
3. No number produced by an AI appears in a document unless a committed script reproduces it.
4. No secrets, credentials or partner-confidential material go into an AI tool.
5. A person opens and checks every citation an AI suggests before it is used.

## How to log

Write one row per session or per PR.

- **Human verification** says who checked what, and how.
- **Outcome** is one of: accepted, modified, rejected.

| Date | Member | Tool | Purpose | Human verification | Outcome |
|---|---|---|---|---|---|
| 2026-10-15/16 | Tamir Yirga | Claude Code (Claude Opus 5.5) | Consolidate the team's knowledge into `docs/`: requirements, ADRs, the decision log, contracts, benchmarks, the test plan and the task plan | All human verification is **pending**: Tamir reviews every file in the docs PR, and each pod reviews its own contracts. Already done: a docs linter (links, statuses, field names, owners), about 40 numbers spot-checked against the archived source files, and an independent AI review of the whole branch with its Critical and Important findings fixed. | Pending review |
| 2026-10-16 | Chih-Liang Wang | Claude Code (Opus) | ING-02: rewrite the placeholder connector against the raw-events and ingest-ledger contracts, plus unit tests | Full suite green (91 passed: 85 unit/contract + 6 smoke). Read the headers off `raw-events` with `print.headers=true` and checked each name against `docs/contracts/raw-events.md`; confirmed the first two ledger records and the `connector_stopped` tally; injected 50 mixed corrupt events and confirmed the garbage line keys to its device and reaches Kafka byte-exact. | Committed on `feat/ing-02-connector-produce`, PR pending. Headers go on Kafka message headers, never in the value, so `schema.json` stays satisfied. |
| 2026-10-16/20 | Yiting Chen | Claude Code (Claude Opus 5.5) | PRC-06 spike: engine-comparison harness, Flink SQL and PySpark jobs, results, benchmark rows T42–T43, ADR-0006 evidence line | Read and validated the harness, results and docs. Re-ran the full benchmark on Oct 20 (3 latency + 3 throughput runs): 0 mismatching rows between engines. `summarize.py` regenerates the RESULTS.md tables unchanged. | Modified: default exactly-once checkpoint alignment, as in the pipeline |
