# Storage & Serving

**Pod:** Storage & Serving. [docs/plan/tasks.md](../../docs/plan/tasks.md) lists the people, and [`.github/CODEOWNERS`](../../.github/CODEOWNERS) requests their reviews.

TimescaleDB schema and retention, the latest-state table, the historical query,
and the Grafana views.

Not started. See storage and freshness in [ADR-0003](../../docs/decisions/adr/0003-storage-and-freshness.md), the [database](../../docs/contracts/database.md) and [dashboards](../../docs/contracts/dashboards.md) contracts, and [What the views show](../../docs/architecture/README.md#what-the-views-show).

**Where your files go in the stack:** the schema as `timescaledb/init/*.sql`, and Grafana provisioning in `grafana/provisioning/`. See [deployment](../../docs/architecture/deployment.md#where-each-pods-files-go).
