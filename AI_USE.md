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
