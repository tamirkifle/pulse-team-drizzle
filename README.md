# Pulse · Team Drizzle

A trustworthy, real-time data platform for wearable devices, built for the Northeastern Experience
Expo, Fall 2026, with industry partner Rahul Suryodai (Meta).

Pulse reads telemetry from a wearable-device emulator, checks every event, keeps bad events in a
dead-letter queue where they can be inspected and replayed, stores history, and shows a live view.
The whole stack runs with Docker Compose.

## Where to find what

| | |
|---|---|
| Start the stack | `make up` (see `make help`) and the [runbook](docs/runbook.md) |
| What the docs are and which one wins | [docs/README.md](docs/README.md) |
| What we must deliver | [docs/requirements.md](docs/requirements.md) |
| How it fits together | [docs/architecture/README.md](docs/architecture/README.md) |
| Why it is built this way | [docs/decisions/](docs/decisions/) |
| What each pod consumes and produces | [docs/contracts/](docs/contracts/README.md) |
| Who builds what, and when | [docs/plan/](docs/plan/tasks.md) |
