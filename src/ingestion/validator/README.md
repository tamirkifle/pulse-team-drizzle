# Validator (ING-04)

**Pod:** Ingestion. Reviewers in [`.github/CODEOWNERS`](../../../.github/CODEOWNERS).

Reads `raw-events`, applies [`emulator/schema.json`](../../../emulator/schema.json),
and writes every line on to `valid-events` or `dlq-events`. Nothing is dropped.

Contracts: [valid-events](../../../docs/contracts/valid-events.md),
[dlq-events](../../../docs/contracts/dlq-events.md).

## Running it

Under Compose it is a core service, started by `make up`. Standalone:

```sh
KAFKA_BOOTSTRAP=localhost:29092 python src/ingestion/validator/validator.py
```

| Variable | Default | |
|---|---|---|
| `KAFKA_BOOTSTRAP` | `localhost:29092` | `kafka:9092` inside the network |
| `RAW_TOPIC` | `raw-events` | input |
| `VALID_TOPIC` | `valid-events` | passed |
| `DLQ_TOPIC` | `dlq-events` | rejected |
| `GROUP_ID` | `pulse-validator` | the consumer group the lag panel shows |
| `SCHEMA_PATH` | nearest `emulator/schema.json`, else `/app/schema.json` | |
| `COMMIT_EVERY_N` / `COMMIT_EVERY_S` | 500 / 2 | flush-then-commit cadence |

## What it guarantees

- **Validation is exactly `schema.json`.** No extra rule lives here.
  `contract_version` is the first 12 hex of its sha256, so a record names the
  revision that passed it.
- **Every failure is in `detail`**, not just the first. A renamed field fails
  twice - `missing_field` and `unknown_field` - and that pair is how schema
  drift is recognised.
- **`reason_code` is the first failure** in the order
  [data-dictionary](../../../docs/contracts/data-dictionary.md#values) lists the
  codes, not in whatever order `jsonschema` happened to yield them. That is what
  makes a renamed field report `missing_field` rather than `unknown_field`.
- **The raw key is reused unchanged**, so a device stays in one partition
  through the whole pipeline.
- **At-least-once.** Offsets are committed only after the produced records are
  flushed, so a crash re-validates rather than losing a line. Duplicates are
  Processing's problem by [ADR-0002](../../../docs/decisions/adr/0002-correctness-model.md).

## What it deliberately does not do yet

| Missing | Why | Lands in |
|---|---|---|
| The alias map (`aliases.json`, `aliases_applied`, `contract_version` suffix `+a<n>`) | It applies only to `origin=dlq_replay`, and nothing can produce a replayed line yet | ING-06 |
| `/metrics` | Needs Prometheus in Compose | ING-07, after REL-02/REL-03 |
| Writing the DLQ to Postgres | Needs TimescaleDB | ING-05, after STO-01 |

`aliases_applied` is therefore always `null`, and ING-04's row in
[tasks](../../../docs/plan/tasks.md) stays open until the alias map lands.

## Open question for the contract

`activity` is an `enum`, and [data-dictionary](../../../docs/contracts/data-dictionary.md#values)
has no code for an enum failure. This maps it to `bad_pattern`, on the grounds
that it is the same shape of failure - a string outside its allowed set. If the
Processing pod wants its own code, that is a dlq-events contract change.
