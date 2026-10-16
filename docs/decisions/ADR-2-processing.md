# ADR-2: Processing — Flink, event identity, late events, dropouts

- **Status:** Draft, proposed for Gate 1 (Fri Oct 16, 2026). Nothing here is decided until approved at Gate 1.
- **Owner:** Garima Daryani (Processing). Reviewers: Yiting Chen (Processing), Tamir Yirga (Tech Lead).
- **Task:** T03
- **Format:** the six parts the partner plan asks for (Context, Options, Decision, Trade-offs, Evidence, Revisit trigger).

Sources used:
- **[PP]** Partner plan (Rahul Suryodai, received Oct 1)
- **[TP]** Team Project Plan v1.0 (Oct 8)
- **[EF]** Team Drizzle emulator findings (Oct 5 tests). These are findings plus proposals.
- **[AD]** Architecture diagram (Option B). This is a proposal.
- **[DD]** Data dictionary, emulator README and sample payloads (the emulator contract)

## Scope

This ADR covers the processing stage: the step that reads `valid-events` from Kafka and writes to TimescaleDB [AD]. Ingestion, validation and the DLQ are covered in ADR-1. Storage and the dashboard are covered in ADR-3.

**Input boundary (following [AD]):** the Validator does the schema, type and range checks. It sends out-of-range values (for example `heart_rate_bpm: 9999`) and other invalid events to `dlq-events`. Flink reads only `valid-events`, so it doesn't repeat those checks. The team plan's line that Processing handles "out-of-range events" [TP §8] is covered by the Validator in this design.

It records four connected decisions:

1. Which processing engine we use
2. How we identify an event, and how we handle duplicates
3. How we handle late and out-of-order events
4. How we detect gaps (dropouts)

---

## Decision 1: Processing engine

**Context**
- The partner wants production-grade tools, and they must be packaged in Docker [PP, Outcome 1].
- Every component must meet a stated requirement [PP].
- Processing must handle event time, late events, duplicates and invalid events, and it must have correctness tests [PP, pod table].
- Our target is p95 end-to-end delay ≤ 5 s at the soak-200 workload [TP §9].
- The engine must also recover from a component that stops mid-run. This is our proposed Failure 2 [TP §3].

**Options**

| Option | For | Against |
|---|---|---|
| A. Apache Flink | Event-time windows and lateness are built in. Keyed state per device. Checkpoints for recovery. | The team is new to it (risk R1, severity 20) [TP §10]. |
| B. Spark Structured Streaming | Common and well documented. Also handles event time and watermarks. | Micro-batches add delay. Per-device sequence state is harder to write. |
| C. Plain Python Kafka consumer | Simple. It's the team's strongest language [TP §3]. | We would have to build state, recovery and event-time logic ourselves. It doesn't give us a "production tool" for Outcome 1. |

**Decision (proposed)**
- **Flink** is the primary engine.
- **Spark** runs only the narrow comparison slice (T11, T41) [TP §3; AD].

**Trade-offs**
- *Easier:* late events, keyed per-device state and recovery after a restart (checkpoints).
- *Harder:* learning curve (R1), and one more JVM service on a 16 GB laptop (R5).

**Evidence**
- At soak-200 we measured about 143 events/s [TP §1; EF]. That is a small load for either engine.
- **T09 Flink spike (Oct 15), for risk R1.** Setup: emulator → throwaway forwarder → Kafka → PyFlink 1.20 job, all in Docker.
  - Workload: emulator `normal-10`, seed 42 (10 devices, 1 Hz each).
  - Environment: MacBook Pro M1 Pro, Docker Desktop (≈8 GB for Docker).
  - Duration: about 2 minutes.
  - Method: read per-device counts in 10 s processing-time windows from the TaskManager log.
  - Result:
    - The job ran (`RUNNING`).
    - All 10 devices appeared, with 9–10 events per device per full window.
    - We injected 5 malformed lines (`corrupt`, anomaly `a-0003`). They were counted as `_unparsed`, not lost, and the job kept running.
  - Not tested yet: checkpoints and restart, event time, de-duplication, delay and memory.
  - Details: [src/processing/spike/README.md](../../src/processing/spike/README.md).

**Revisit trigger**
- This is R1's own trigger: if by **Fri Oct 23** no event has gone from the emulator through Flink to the live view, switch the core to Spark (Plan B). Flink then stays for the comparison slice only [TP §10]. This is decided at T23.
- We also revisit if p95 delay is above 5 s on the 16 GB laptop by Oct 30 (R5).

---

## Decision 2: Event identity and duplicates

**Context**
- The partner wants validation of event identity, and reconciliation of duplicate events against the control record [PP].
- The emulator gives us `device_id` and `seq`, with `seq` counting per device [DD]. But that pair is **not unique**:
  - `seq` restarts at 1 every time the profile changes [DD README; EF].
  - Two emulator instances both start at `pulse-dev-001` [EF].
- Duplicates can come from:
  - a connector restart, if it re-reads lines it already sent to Kafka (an assumption, to be confirmed with Ingestion)
  - Flink replaying from a checkpoint after a failure
  - a corrected event being replayed from the DLQ (T31)

**Options**
- A. `(device_id, seq)`: simple, but wrong after a profile change.
- B. `(device_id, ts)`: also not safe. A late event keeps its original `ts` [DD], and two events from one device could share a millisecond timestamp.
- C. `(source, run, device_id, seq)` [EF proposal]:
  - `source` is the emulator instance.
  - `run` is one profile period of that instance.
- D. A generated UUID per event. This doesn't help, because a duplicate would get a new UUID.

**Decision (proposed)**
- Event identity is **`(source, run, device_id, seq)`** [EF; AD].
- Writes to `telemetry` are an **idempotent upsert** on that key [EF; AD]. A repeated event changes nothing.
  - Proposed write rule: **"insert, do nothing if the key already exists"**, not "replace". That way a later copy can't overwrite the original row, for example by flipping its `is_late` flag. To agree with Richa (T16/T17); see open question 7.
- Flink also counts duplicates it sees, so that reconciliation can report them (Metric 1 [TP §9]).
- **How Flink spots a duplicate:**
  - Flink remembers the `seq` values it has seen for each `(source, run, device_id)`.
  - It forgets each one after **N minutes**, using Flink's built-in State TTL (one setting).
  - N is open (open question 6). It should cover the longest gap between two copies of an event that our own pipeline can create.
  - The emulator itself has no duplicate scenario [DD README].
  - Duplicates from a Flink restart are not caught by this memory, because the memory is also rewound to the checkpoint. The database upsert catches them.

**Trade-offs**
- *Easier:* Flink can run at-least-once with checkpoints plus the upsert. We don't need end-to-end exactly-once transactions into the database.
- *Easier:* DLQ replay is safe.
- *Risk (low):* if N is too short, a duplicate that arrives after Flink has forgotten the original is counted as "late" instead of "duplicate".
  - The stored data stays correct, because the upsert keeps one row. Only the duplicate count is wrong.
  - Memory cost is small. Rough estimate: soak-200 at ≈143 events/s for 10 minutes ≈ 86,000 seq values. To be measured in T18.
- *Harder:* `source` and `run` are not emulator fields [DD], so the pipeline has to add them.
  - `source` (`source_id`) is already used as the Kafka key on `raw-events` [AD]. That means Ingestion attaches it before processing.
  - The diagram doesn't say who assigns `run` (see open question 1).

**Evidence**
- [EF] observed that `seq` restarts on a profile change, and that `device_id` is reused across instances.
- The diagram's `valid-events` key is `(source_id, device_id)` [AD]. That keeps one device's events in order on one partition.

**Revisit trigger**
- The team cannot agree how `run` is detected.
- Or reconciliation (T20) finds two different events with the same key.

---

## Decision 3: Late and out-of-order events

**Context**
- The partner wants event-time behavior and a policy for late events [PP, pod table].
- Late events keep their original `ts` and `seq`, so arrival order is not the same as event-time order [DD].
- Invalid data is never dropped silently [PP]. We read that rule as applying to late events too.
- The live view must meet p95 ≤ 5 s [TP §9].

**Options**
- A. Process events in arrival order, ignoring event time. Simple, but per-minute values are wrong when events are late.
- B. Use event time with a lateness bound, and drop anything that arrives after the bound. Not allowed: that's a silent drop.
- C. Use event time with a lateness bound, and **store every late event with a flag** [EF proposal].

**Decision (proposed)**
- Use **event time** from the `ts` field. Watermarks allow a **10 s lateness bound** [EF].
- **Every event is written to `telemetry`.** Nothing is dropped.
- **The late rule:** Flink keeps the highest `seq` seen per `(source, run, device_id)`. A new event whose `seq` is lower than that highest value, and not a duplicate, is stored with `is_late = true` [AD shows "is_late flag"].
  - Example: #44 arrives, then #48, then #45. Event #45 is marked late.
- **The live view does not wait for the bound** [EF]. Current state (`device_state`) updates when an event arrives.
- The bound matters only for event-time windows, for example the per-minute aggregate `telemetry_1m` (T25, Yiting).

**Trade-offs**
- *Easier:* the live view stays fresh. The 10 s bound doesn't count against the 5 s target, because the live view doesn't wait for it.
- *Harder:* a per-minute window closes about 10 s after its minute ends. We still need a rule for events that arrive after that (see open questions).

**Evidence**
- When we injected events 5 s late, they arrived **5.0–7.7 s late** [EF].
- The default `delay_s` is 5 [DD README]. A 10 s bound covers what we measured, with margin.

**Revisit trigger**
- Late events arrive more than 10 s late in tests (for example with a larger `delay_s`, or under soak-200 load).
- Or the per-minute aggregate is too slow for the historical question.

---

## Decision 4: Gaps (dropouts)

**Context**
- The partner wants loss detected and reconciled against the control record [PP].
- During a dropout a device is silent, but its `seq` keeps counting. So a dropout shows up as a jump in `seq` [DD].
- Our Metric 1 is 0 unexplained events in a 30-minute run, with source-side gaps detected and labeled [TP §9].

**Options**
- A. Detect gaps by **time**: no event for N seconds. This depends on the device rate. The measured silence (11.5–14 s for a nominal 10 s) doesn't line up with the control record.
- B. Detect gaps by **seq**: keep the last `seq` per `(source, run, device_id)`. A jump greater than 1 is a gap from `last + 1` to `new − 1` [EF proposal].

**Decision (proposed)**
- **Classify gaps by `seq`, never by time** [EF].
- Flink keeps the highest `seq` per `(source, run, device_id)` in keyed state (checkpointed).
- When a jump appears, Flink writes one gap record with: the key, the first and last missing `seq`, and the times before and after the gap.
- These records go to the `quality_events` table [AD]. Its columns depend on data contract v1 (T13, Tamir) and T17 (Richa).
- A late event that fills part of a recorded gap is not a gap. How we update the gap record in that case is an open question.
- A `seq` reset to 1 (a new profile) starts a new `run`. It is not a gap.

**Trade-offs**
- *Easier:* the result matches the control record exactly. Ground truth gives `first_missing_seq` and `last_missing_seq` [DD].
- *Harder:* a gap is only seen when the device sends again. A device that never comes back needs a separate "silent device" check. It also can't tell a dropout from loss during a connector disconnect without the ingest ledger (R9, T32).

**Evidence**
- In every run [EF], the dropout `seq` gaps matched `first_missing_seq` / `last_missing_seq` in the control record exactly.
- Sample `dropout-gap.md` shows `seq` 4812 → 4822 [DD].

**Revisit trigger**
- Reconciliation (T20, T37) finds gaps that Flink missed or mislabeled.
- Or the live view needs a device marked "silent" before it sends again.

---

## Open questions (need an answer before or at Gate 1)

1. **Who assigns `run`, and how is a new run detected?** `source` comes from Ingestion [AD]. For `run`, two ways are possible:
   - **(a) In Processing:** Flink sees a device's `seq` drop back to 1 and starts a new run. Processing would own this (Garima).
   - **(b) In Ingestion:** the connector notices the profile change and stamps `run` on each line. Ingestion would own this (T06/T15).
   - To decide with Tamir (Tech Lead) and add to data contract v1 (T13).
2. **Events later than 10 s:** they are still stored with `is_late`. But should they also update a per-minute window that already closed, or only be counted?
3. **Gap ownership (pending):** T24 (Flink gap rules) and T32 (Chih-Liang, source-gap detection from `seq`) overlap. Who labels a gap as a dropout versus connector loss?
4. **Silent device:** do we need a time-based "device silent" status for the live view (`device_state`)? If yes, what threshold?
5. **Decision numbers:** the other ADRs use D-numbers (for example D13–D17 in ADR-3). Which D-numbers belong to ADR-2?
6. **How long Flink remembers seen seqs (N):** this depends on whether the connector can re-send lines after a reconnect, and how far back. Asked Chih-Liang (T15).
7. **Write rule for `telemetry`:** "insert, do nothing if the key exists" or "replace"? Asked Richa (T16/T17).

Resolved in the draft (Garima, Oct 15), still to be approved at Gate 1:
- Table name: `quality_events`, as in the architecture diagram. The tracker's T24 still says `quality_flags` and needs updating.
- Out-of-range values: the Validator handles them, as in the architecture diagram (see Input boundary).
