# AI Use Log

| Date | Member | Tool | Purpose | Human verification | Outcome |
|---|---|---|---|---|---|
| 2026-10-16 | Chih-Liang Wang | Claude Code (Opus) | ING-02: rewrite the placeholder connector against the raw-events and ingest-ledger contracts, plus unit tests | Ran `pytest tests/unit tests/contract` (85 passed). Checked every header name and the producer settings against `docs/contracts/raw-events.md`. Smoke tests still pending: no Docker on this machine yet. | Committed on `feat/ing-02-connector-produce`, PR pending. Headers go on Kafka message headers, never in the value, so `schema.json` stays satisfied. |
