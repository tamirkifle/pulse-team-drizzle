# Reliability / DevOps

**Pod:** Reliability/DevOps. [docs/plan/tasks.md](../../docs/plan/tasks.md) lists the people, and [`.github/CODEOWNERS`](../../.github/CODEOWNERS) requests their reviews.

Owns the Docker environment, CI, health metrics, failure injection, recovery
tests, the runbook, profiling support, and demo reliability.

| Path | What it is |
|---|---|
| `../../docker-compose.yml` | The whole stack, one command |
| `../../infra/kafka/create-topics.sh` | The four topics |
| `../tools/` | Operator and test harnesses |
| `drills/` | `make f1` and `make f2`: the F1 and F2 failure drills, timed (REL-04) |
| `../tools/bench/` | `make bench`: the unified bench, with the machine block every result carries (REL-06) |
| `../../docs/runbook.md` | Rules for a measured run |

See `docs/runbook.md` before any measured run. Three of its four rules come from
behaviour the emulator does not document.
