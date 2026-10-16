# AI Use Log

| Date | Member | Tool | Purpose | Human verification | Outcome |
|---|---|---|---|---|---|
| 2026-10-16 | Chih-Liang Wang | Claude Code (Opus) | ING-02: rewrite the placeholder connector against the raw-events and ingest-ledger contracts, plus unit tests | Full suite green (91 passed: 85 unit/contract + 6 smoke). Read the headers off `raw-events` with `print.headers=true` and checked each name against `docs/contracts/raw-events.md`; confirmed the first two ledger records and the `connector_stopped` tally; injected 50 mixed corrupt events and confirmed the garbage line keys to its device and reaches Kafka byte-exact. | Committed on `feat/ing-02-connector-produce`, PR pending. Headers go on Kafka message headers, never in the value, so `schema.json` stays satisfied. |
