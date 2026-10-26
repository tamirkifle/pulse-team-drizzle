# PRC-09: can Spark run ADR-0002? (Plan B readiness)

**Answer: yes.** Both engines apply the [ADR-0002](../../../docs/decisions/adr/0002-correctness-model.md)
late and gap rules on the late and dropout samples. PyFlink passes every check. Spark passes
only **without a Spark watermark on the stateful step**; with one, it drops late events (see 2).
For the Oct 23 Plan B decision (ADR-0006).

| Engine | API | Result on the PRC-09 input | Run time (laptop, Docker) |
|---|---|---|---|
| PySpark 3.5.3 | `applyInPandasWithState`, no timeout | **PASS** | ≈ 5 min for 40 micro-batches |
| PySpark 3.5.3 | `applyInPandasWithState`, `EventTimeTimeout` + `withWatermark` | **FAIL**: drops the 12.5 s-late event (128 of 129 events out) | 5 min 22 s |
| PyFlink 1.20.0 | `KeyedProcessFunction` + event-time timer | **PASS** | ≈ 50 s |

## What the jobs do

The rule is written once, in [`adr0002.py`](adr0002.py), and both jobs call it, so the engines
run the same logic. Per `(source_id, run_id, device_id)`:

- **Late:** the watermark is max `ts` seen − 10 s. An event below it is kept with `is_late` set.
- **Gaps:** a seq jump opens a pending gap. The gap is reported once the watermark passes the
  event that revealed it. A missing seq that arrives after that is reported as a `gap_fill`.
  Emulator late events keep their seq, so a gap reported at once would be false.
- **Duplicates:** flagged and kept. Dedup is not in scope here.

[`make_samples.py`](make_samples.py) widens the two samples into 1 Hz streams and writes the
expected result by construction. [`check.py`](check.py) compares a job's output with it:

| Case | Expected | Spark | Flink |
|---|---|---|---|
| `late-event.json` (dev-002, seq 1104) held 6.5 s, like the emulator | kept, not late, no gap | ✓ | ✓ |
| dev-002 seq 1115 held 12.5 s (past the bound) | kept, `is_late`, gap 1115 reported, then `gap_fill` | ✓ | ✓ |
| `dropout-gap.md` (dev-003, 4812 → 4822) | gap 4813–4821 | ✓ | ✓ |
| dev-002 seq 1120 sent twice | one duplicate | ✓ | ✓ |
| dev-001, run 2 restarts at seq 1 | no gap, no duplicate | ✓ | ✓ |
| every input event | out exactly once | ✓ 129/129 | ✓ 129/129 |

## What was hard

1. **Spark loses arrival order inside a micro-batch.** The shuffle before `applyInPandasWithState`
   does not keep order within a key, so the job sorts each key's rows by `line_no` before
   applying the rule. The valid-events contract carries `line_no`, so Plan B depends on that
   field staying in the contract.
2. **Spark drops late rows when the stateful step has a watermark.** With `withWatermark` plus
   `EventTimeTimeout`, Spark filters out rows below its watermark before our function runs,
   with no error. Seq 1115 never reached the job, so it was neither stored nor flagged. That
   breaks ADR-0002 ("never dropped"). The variant that passes uses `NoTimeout`. Its cost: a
   key that goes silent keeps its pending gap until the key sends again. Spark's watermark
   also trails by one batch, so the drop only appears once batches are small (about 1 s of
   input each, as with a 1 s trigger on Kafka). With 8 large batches the same job passed.
3. **PyFlink: a Python key selector reorders events.** `key_by(lambda …)` runs as its own
   Python operator at the job's default parallelism. With a parallelism-1 source and a
   default of 2, events reached it round-robin, and per-key order was gone before the keyed
   state: false gaps on every other seq, run 2 marked as duplicates of run 1. The fix is to keep
   the default parallelism at the source's and raise it only on the keyed step. **PRC-02 needs
   the same rule:** the key selector's parallelism must match the Kafka source's.
4. **Flink was the easier engine.** `KeyedProcessFunction` sees every event whatever the
   watermark, and its timers fire on Flink's watermark, so a silent key's gap is still
   reported. At the end of a bounded input, the final watermark fires all of them.

## Points for the Plan B decision

- **The issue's done-when needs one correction.** "Every late event with `is_late` set" does not
  hold for emulator late events: they arrive 4–8 s late, inside the 10 s bound, so ADR-0002
  keeps them without the flag. Only events past the bound get it (seq 1115 here). Both engines
  do exactly that.
- **If Plan B starts:** `NoTimeout`, sort by `line_no`, and reconciliation (PRC-05) to close the
  gaps of silent keys. Spark is also slower on this input, ≈ 5 min against ≈ 50 s. That is
  40 micro-batches of a few events each, so it is not a throughput number: PRC-06 measures that.

## Spike code, not a library

Everything in this folder is evidence for the Plan B decision. Pipeline code must not import
it: the folder is not a Python package (the jobs and the tests load `adr0002.py` by path), and
nothing here is maintained after the decision.

- **The production rule belongs to PRC-02**, as a module in [`../job/`](../job/), next to
  `valid_event.py`, with its own tests. `adr0002.py` is a reference for it: the rule as tested
  here, and the traps under "What was hard".
- **Mapping to the database is PRC-02's sink, not the rule.** The rows here (`event`, `gap`,
  `gap_fill`) describe what happened. Writing them to the
  [database contract](../../../docs/contracts/database.md)'s `telemetry` and `quality_events`
  means: the `kind` values `late`, `duplicate`, `gap_pending`, `gap_closed`; no second
  telemetry row for a duplicate; and leaving `is_late` out of the upsert's `DO UPDATE SET`, so
  the first arrival's flag stands. Two choices the contract leaves open, to settle with
  Storage & Serving:
  - a gap of several seqs: one `gap_pending` row per missing seq, or one row per gap plus a
    `last_missing_seq` column (the table has one `seq`, "the first missing seq");
  - `detected_at`, which is part of the key: event time makes a replay after a restart write the
    same key, so the upsert catches it; wall-clock time would add a second row.

## Not covered

- Input from files, not Kafka. No database writes. One machine.
- No key that goes silent with a pending gap, so Flink's timer path is not exercised on its own.
- F2 for Spark (kill, restart from the checkpoint, count stored duplicates). The issue says to
  run it only if Plan B looks likely.

## Run it

Needs Docker and Git Bash (Windows) or any bash. Uses `pulse-flink:1.20.0` (`infra/flink`)
and builds `prc09-spark:3.5.3` (`spark/Dockerfile`).

```bash
./run.sh spark none     # PASS
./run.sh spark event    # FAIL: shows the dropped late row
./run.sh flink          # PASS
```

Unit tests for the shared rule: `pytest tests/unit/test_plan_b_core.py`.
