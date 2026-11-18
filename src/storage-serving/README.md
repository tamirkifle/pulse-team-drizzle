# Storage & Serving

TimescaleDB stores the pipeline's data; Grafana shows it. Contracts:
[database](../../docs/contracts/database.md) and
[dashboards](../../docs/contracts/dashboards.md).

## TimescaleDB (`timescaledb/`)

- `init/`: the schema, applied in name order on an empty database
  (`make db-reset` re-applies it): `010_tables.sql` (tables),
  `020_telemetry_1m.sql` (the 1-minute history aggregate),
  `030_retention.sql` (retention).
- `checks/`: SQL checks, run against the stack:

  ```bash
  docker exec -i pulse-timescaledb psql -U pulse -d pulse < src/storage-serving/timescaledb/checks/<file>.sql
  ```

  | File | Checks |
  |---|---|
  | `smoke.sql` | The write guards and the contract queries on its own rows (source `smoke`); stops with an error if a check fails, then rolls back |
  | `sample_device_state.sql` | The live view, with five sample devices |
  | `sample_run.sql` | The history dashboard, with a 30-minute sample run |
  | `sample_trust.sql` | The DLQ and source connection panels |
  | `late_history.sql` | Late events and replays land in the right history minute |
  | `bench_device_state.sql` | Benchmark: `device_state` against a naive scan of `telemetry` (STO-06, read-only) |

  Sample rows use `source_id = 'sample'`; each file says how to remove them.

## Grafana (`grafana/provisioning/`)

Dashboards as code, loaded into the **Pulse** folder (not editable in the UI;
change the JSON). <http://localhost:3000>, admin / admin.

| Dashboard | File | Shows |
|---|---|---|
| Live view | `live-view.json` | Each device now: active or silent (5 s), freshness |
| History | `history.json` | Heart rate over time, by device and by activity |
| Trust and health | `trust-health.json` | Can the data be trusted now: DLQ, lag, delay, quality events, source connection |

After changing a JSON file: `docker compose restart grafana`.
