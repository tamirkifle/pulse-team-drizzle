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
| 2026-10-16 | Yiting Chen | Claude Code (Claude Opus 5.5) | PRC-06 spike (tracker T11, T41): engine-comparison harness (`src/processing/engine-comparison/`), Flink SQL and PySpark per-minute jobs, recorder, benchmark tools, results, benchmark rows T42–T43 and an ADR-0006 evidence line | Done: 3 latency + 3 throughput runs on M5; every output row compared between the two engines (0 mismatches); the emulator checked against `CHECKSUMS.sha256`. Yiting re-ran the latency test herself (run 4, Oct 16): correctness and Flink delay reproduced; Spark showed one ≈11 s stall, which is reported in RESULTS.md and T42, not dropped. **Pending before merge:** Yiting reads every line; review by another pod in the PR. | Pending review |
