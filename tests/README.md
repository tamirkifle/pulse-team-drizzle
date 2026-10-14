# Tests

```bash
pip install -r tests/requirements.txt

pytest tests/unit tests/contract     # no Docker needed, runs in CI
pytest                               # everything; smoke skips if the stack is down
make up && pytest                    # everything, for real
```

| Layer | Needs | What it protects |
|---|---|---|
| `unit/` | nothing | Partition-key extraction and the L1-L7 loss taxonomy |
| `contract/` | nothing | `schema.json` as the source of truth for fields and ranges |
| `smoke/` | `make up` | Stack comes up, topics exist, real events still match the contract |

## Why the contract tests matter most

The Oct 12 call decided the emulator's `schema.json` is the source of truth, not
the original plan. These tests make that enforceable: if Rahul ships a new schema,
CI goes red the same day.

They also pin two distinctions the validator must get right:

- **Late is not a schema failure.** `late-event.json` is valid. A late event must
  not land in the DLQ for the wrong reason.
- **A renamed field fails twice** - the required name is missing *and* the new
  name is not allowed. That double failure is what makes drift detectable at all.

## Known limit encoded here

`device_id` must match `^pulse-dev-[0-9]{3}$`, so **above 999 devices the contract
breaks**. `test_device_id_pattern_is_enforced` keeps that visible. Do not load-test
past 999.
