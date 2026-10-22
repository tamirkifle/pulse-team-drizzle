# Decision log

The smaller decisions, one row each. A decision belongs here when it does not meet
the ADR test.

**The ADR test:** a decision is an ADR if it shapes a component, a boundary, or a
guarantee one pod relies on from another, *and* reversing it would change more than
one pod's code. See [the ADR template](adr/0000-template.md). Architecture decisions
live in [`adr/`](adr/).

**Status** is one of these:

- `Draft`: the team chose it.
- `Accepted · partner <date>`: the partner signed it off. The date links to a note
  in [meetings](../meetings/).
- `Superseded by …`

To change a row, add a new row and mark the old one superseded.

| id | date | decision | why | status | link |
|---|---|---|---|---|---|
| L-schema | 2026-10-12 | The emulator's `schema.json` is the field contract (fields, types, ranges), not the original plan | The emulator is what we actually receive | Accepted · partner 2026-10-12 | [Oct 12](../meetings/2026-10-12-partner-call.md), [`emulator/schema.json`](../../emulator/schema.json) |
| L-ids | 2026-10-15 | `device_id` matches `^pulse-dev-[0-9]{3,}$`, so ids past 999 are valid. This withdraws our own Oct 12 mitigation, "no load tests above 999 devices". Every copy of the pattern (validator, key scan, tools) uses `{3,}`. | Rahul's corrected `schema.json` (a documentation fix; the stream is unchanged) | Accepted · partner 2026-10-15 | [Oct 15](../meetings/2026-10-15-partner-reply.md) |
| L-sensors | 2026-10-12 | Accelerometer, gyroscope and GPS are out of scope | The emulator does not send them | Accepted · partner 2026-10-12 | [Oct 12](../meetings/2026-10-12-partner-call.md) |
| L-rate | 2026-10-07 | Plan against ≈143 ev/s at `soak-200`, not the nominal 200 | The measured delivered rate ([T01](../benchmarks.md#tests)) | Accepted · partner 2026-10-07, 2026-10-12 | [Oct 7](../meetings/2026-10-07-partner-signoff.md) |
| L-dashboard | 2026-10-15 | Exactly two Grafana views and one history question. **Live view:** latest readings per device, active or silent, freshness against 5 s. **Trust and health view:** stored, DLQ count by reason, unaccounted (must be 0), ingest rate, lag, end-to-end delay. **History:** heart-rate trend over a run, by activity and device. No custom front end, and no more than this. | The partner's own dashboard expectations | Accepted · partner 2026-10-15 | [dashboards contract](../contracts/dashboards.md) |
| L-failures | 2026-10-15 | **F1:** a bad-data burst of 50 corrupt events (mixed) plus a 15 s schema change. **F2:** kill the Flink TaskManager mid-run. Both are detected on the health view in ≤ 2 min, and recovery is timed over 3 runs. | Gate 1 draft, approved unchanged | Accepted · partner 2026-10-15 | [test plan](../test-plan.md#failure-scenarios) |
| L-comparison | 2026-10-15 | One comparison slice: the 1-min average heart rate per device from `valid-events`, run on Flink and on Spark with the same Kafka input | Gate 1 draft, approved unchanged | Accepted · partner 2026-10-15 | [test plan](../test-plan.md#engine-comparison) |
| L-profiling | 2026-10-15 | A 30-min `soak-200` baseline with the delay split by stage. Tools: py-spy, Flink metrics, `pg_stat_statements`, Prometheus. Fix the largest stage, then run 3 times before and 3 times after. | Gate 1 draft, approved unchanged | Accepted · partner 2026-10-15 | [test plan](../test-plan.md#profiling-method) |
| L-ci | 2026-10-12 | CI is GitHub Actions in this private repo, with the emulator vendored. Rahul gets access. | Approved on the Oct 12 call | Accepted · partner 2026-10-12 | [Oct 12](../meetings/2026-10-12-partner-call.md) |
| L-emulator | 2026-10-15 | The emulator's behaviour is frozen until Dec 8 | So the baselines hold | Accepted · partner 2026-10-15 | [Oct 15](../meetings/2026-10-15-partner-reply.md) |
| L-keys | 2026-10-15 | The data topics (`raw-events`, `valid-events`, `dlq-events`) are keyed by `device_id`. The connector byte-scans each raw line for the first `pulse-dev-[0-9]{3,}`. If there is no match, the key is `unknown` and the `flags` header gets `key_fallback`. `valid-events` and `dlq-events` keep the raw line's key. `ingest-ledger` is keyed by `source_id` on 1 partition. `source_id` is a header. Each data topic has 3 partitions. **This changes the partner-approved draft diagram**, which keys `raw-events` by `source_id`, so it needs partner sign-off at the architecture review. **Options:** keying by `source_id` (the diagram) puts every line in one partition: it keeps total arrival order per source, but it leaves no parallelism. Keying by `device_id` keeps per-device order, which is all [ADR-0002](adr/0002-correctness-model.md) needs, and it spreads the load over the 3 partitions. Rejected: a null key, which loses order, and parsing JSON in the connector, which risks eviction. | Both keys keep per-device order. `device_id` adds parallelism, and malformed lines still carry the id as text ([T37](../benchmarks.md#tests)). | Draft | [raw-events contract](../contracts/raw-events.md) |
| L-measure-env | 2026-10-15 | Every reported success-criteria number comes from the demo laptop: `soak-200`, the full Compose stack, a 30-min run. M5 is timed on a clean laptop by someone who did not write the setup. CI produces no numbers. | One machine means one set of conditions, and the numbers match what the Expo shows | Draft | [test plan](../test-plan.md#acceptance-checks) |
| L-demo-profile | 2026-10-15 | The demo stack is the core pipeline only (no Spark, no tools), sized with `make mem` once Flink and TimescaleDB are in Compose | Spark is not needed on Dec 8, and the demo must fit the smallest team laptop | Draft | [deployment](../architecture/deployment.md) |
| L-db-v1 | 2026-10-21 | Database and dashboards contracts move to v1. `telemetry_1m.samples` is `bigint` (it is `count(*)`), a type change from v0. `dlq_events` is cleaned by a scheduled job. `quality_events` and `ingest_ledger` are hypertables with 1-day chunks. `telemetry_1m` refreshes every minute with a 10-min look-back plus a full refresh at run end. Reconciliation runs after the run only; the Unaccounted panel shows *pending* during a run. The silent threshold is 5 s. | Settles the v0 open questions (X-02). No reader used `samples` as integer yet, and the init script (STO-01) was tested against these shapes. | Draft | [database](../contracts/database.md#decisions-v1), [dashboards](../contracts/dashboards.md#decisions-v1) |
