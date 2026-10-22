# Processing

**Pod:** Processing. [docs/plan/tasks.md](../../docs/plan/tasks.md) lists the people, and [`.github/CODEOWNERS`](../../.github/CODEOWNERS) requests their reviews.

Flink job reading `valid-events`: event-time windows, late-event flagging,
deduplication, and an idempotent upsert into TimescaleDB.
Spark runs the same rule on the same input for the comparison slice only.

Not started. See the correctness model in [ADR-0002](../../docs/decisions/adr/0002-correctness-model.md), the engine choice in [ADR-0006](../../docs/decisions/adr/0006-stream-processing-stack.md), and the [valid-events](../../docs/contracts/valid-events.md) and [database](../../docs/contracts/database.md) contracts.

**Where your files go in the stack:** submit a job in this folder with `make flink-run JOB=<job>.py`. It runs from the `flink-client` container, where this folder is mounted at `/opt/pulse/processing`. See [deployment](../../docs/architecture/deployment.md#where-each-pods-files-go).
