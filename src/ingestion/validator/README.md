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
| `ALIASES_PATH` | `aliases.json` next to `validator.py` | `/app/validator-conf/aliases.json` under Compose |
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

## The alias map (ING-06)

`aliases.json` maps a renamed field to its schema name, for replayed lines only
(`origin=dlq_replay`). Live lines are never mapped (stretch goal S1). The rules are in
[valid-events.md#rules](../../../docs/contracts/valid-events.md#rules).

- **It ships empty** (`{"version": 0, "aliases": {}}`). Adding the rename is the
  "update validation" step of F1 ([ADR-0009](../../../docs/decisions/adr/0009-dlq-replay-path.md)).
- **It is re-read when it changes** (its mtime, size or inode), checked on each
  replayed line. Under Compose this folder is mounted at `/app/validator-conf`, a
  folder and not the file, because an editor saves by rename. An edit reaches the
  container after a short delay (44 ms measured idle on Docker Desktop).
- **A file it cannot read keeps the previous map** and logs an error. A missing file
  is the empty map. The alias file never stops live validation.
- **What it writes:** `aliases_applied` lists the schema names it filled in, and
  `contract_version` gets `+a<version>`. A replayed line that still fails keeps its
  original bytes in `raw_line_b64`.

## Open question for the contract

`activity` is an `enum`, and [data-dictionary](../../../docs/contracts/data-dictionary.md#values)
has no code for an enum failure. This maps it to `bad_pattern`, on the grounds
that it is the same shape of failure - a string outside its allowed set. If the
Processing pod wants its own code, that is a dlq-events contract change.
