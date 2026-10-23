# Seams

Each seam has one contract, one producer pod and one consumer pod. The consumer
builds against the contract's example messages, so it never waits for the producer.
The integration check is the first end-to-end proof that the two sides match.

| seam | contract | producer pod | consumer pod | what the consumer can build before the producer exists | integration check |
|---|---|---|---|---|---|
| Emulator → connector | [source](../contracts/source.md) | (vendored) | Ingestion | Everything. The emulator runs today with `make up`. | T1.1: raw lines match what the emulator sent over 30 min |
| Connector → validator | [raw-events](../contracts/raw-events.md) | Ingestion (connector) | Ingestion (validator) | The validator, fed by a script that produces the contract's example lines with headers | The validator reads 1 min of live connector output; every normal line is valid, and every injected bad line is in the DLQ |
| Connector → reconciliation | [ingest-ledger](../contracts/ingest-ledger.md) | Ingestion (connector) | Processing (reconciliation) | Reconciliation logic over a hand-written ledger (the `gap` example) | T1.3 and T1.7: a forced eviction or disconnect produces a `gap` that covers exactly the missing seqs |
| Validator → Flink / Spark | [valid-events](../contracts/valid-events.md) | Ingestion (validator) | Processing | The Flink job, fed by a script that produces the contract's example messages to `valid-events` | Flink stores 10 min of live validator output with 0 parse errors |
| Validator → ingest sink | [dlq-events](../contracts/dlq-events.md) | Ingestion (validator) | Ingestion (ingest sink, replay) | The sink and replay, fed by the three contract examples | Every `dlq-events` message has a `dlq_events` row, and the counts match |
| Connector → ingest sink | [ingest-ledger](../contracts/ingest-ledger.md) | Ingestion (connector) | Ingestion (ingest sink) | The sink, fed by the contract's ledger examples | Every `ingest-ledger` message has an `ingest_ledger` row, and the counts match |
| Flink / sink / reconciliation → database | [database](../contracts/database.md) | Processing, Ingestion | Storage & Serving | The schema, the views and the queries, over hand-inserted rows | The live view shows live `device_state` rows; the history panel shows `telemetry_1m` |
| Services → Prometheus | [metrics](../contracts/metrics.md) | All pods | Reliability/DevOps | Scrape config and panels, against a stub `/metrics` endpoint | Every metric in the contract is scraped from the running stack |
| Database / Prometheus → Grafana | [dashboards](../contracts/dashboards.md) | Storage & Serving | Users | — | F1 turns the DLQ panel red within 2 min; F2 turns lag and freshness red within 2 min |
