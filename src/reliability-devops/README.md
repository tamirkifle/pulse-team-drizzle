# Reliability / DevOps

**Owner:** Aryan Singh · **Backup:** Chih-Liang Wang

Owns the Docker environment, CI, health metrics, failure injection, recovery
tests, the runbook, profiling support, and demo reliability.

| Path | What it is |
|---|---|
| `../../docker-compose.yml` | The whole stack, one command |
| `../../infra/kafka/create-topics.sh` | The four topics |
| `../tools/` | Operator and test harnesses |
| `../../docs/runbook.md` | Rules for a measured run |

See `docs/runbook.md` before any measured run. Three of its four rules come from
behaviour the emulator does not document.
