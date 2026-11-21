# Pulse docs

This folder is the team's single source of truth for how Pulse is built.

## Which source wins

**The latest decision the partner approved wins. The project plan (MVP v1.0) is the
base underneath.**

- Partner decisions are recorded by date in [meetings](meetings/). Each one is
  linked from an ADR or a decision-log row.
- Measurements are evidence for decisions, not decisions themselves.

## Index

| doc | what it answers | owner pod |
|---|---|---|
| [requirements.md](requirements.md) | What must the pipeline do, how fast, how correct, and within which limits? | Tech Lead |
| [architecture/README.md](architecture/README.md) | How do the parts fit together, and why is each one there? | Tech Lead |
| [architecture/deployment.md](architecture/deployment.md) | Which Compose services, ports, images, profiles and limits are there? | Reliability/DevOps |
| [decisions/adr/](decisions/adr/) | Why is the architecture this way? (one decision per file) | Tech Lead |
| [decisions/log.md](decisions/log.md) | What smaller decisions were made, and are they Draft or signed off? | Tech Lead |
| [contracts/](contracts/README.md) | What exactly does each pod consume and produce at each seam? | The producing pod |
| [emulator-behaviour.md](emulator-behaviour.md) | How does the source really behave, including what its docs leave out? | Ingestion |
| [benchmarks.md](benchmarks.md) | Where does each number come from (machine, date, runs, script)? | Reliability/DevOps |
| [results/](results/) | What did the measured success criteria show (M6, M7)? | The criterion's owners |
| [test-plan.md](test-plan.md) | How do we prove each success criterion, F1/F2, the comparison and the improvement? | Reliability/DevOps (QA Lead) |
| [runbook.md](runbook.md) | What are the rules for any measured run, and how do I tell "no data" cases apart? | Reliability/DevOps |
| [risk-register.md](risk-register.md) | What could stop us, what is Plan B, and what triggers it? | Project Manager |
| [stretch-goals.md](stretch-goals.md) | What could we add after the core checks pass, and under which rules? | Project Manager |
| [plan/](plan/tasks.md) | Who builds what, against which seam, by which milestone? | Project Manager |
| [plan/github-project.md](plan/github-project.md) | How do I track my task on the GitHub Project board? | Project Manager |
| [meetings/](meetings/) | What did the partner decide, and when? | Client Liaison |
| [templates/](templates/) | Meeting minutes, the Thursday status report and the ADR template | — |
| [../AI_USE.md](../AI_USE.md) | How may we use AI tools, and how do we log it? | Storage & Serving |

## Who owns what

Each doc and folder belongs to a pod (the index above). The people in each pod are
listed once, in [`docs/plan/tasks.md`](plan/tasks.md). Reviewers are requested
automatically from [`.github/CODEOWNERS`](../.github/CODEOWNERS), which is the only
file that maps paths to people. Change both when roles change.

## Changing a doc

1. **Open a PR.** Docs change like code.
2. **A contract change needs a review from the consuming pod.** See the
   [change process](contracts/README.md#change-process).
3. **A new architecture decision is a new ADR** that supersedes the old one, and a
   smaller decision is a new decision-log row. Never rewrite an accepted decision in
   place.

## Note on partner material

Partner decisions are recorded here by date. The original correspondence is held by
the Client Liaison. This differs on purpose from the project plan, which planned to
keep the sign-off email in `docs/meetings/`.
