# ING-02 demo

Five segments, about five minutes with narration. Run it with
`./src/ingestion/demo.sh`, which pauses between segments, or
`./src/ingestion/demo.sh --no-pause` to produce output you can paste into a PR.

## Why this demo exists

There is no consumer in the system yet - no validator, no Flink, no database,
no Grafana - so ingestion cannot be shown as "data appearing on a screen". What
it can show is the two things already settled inside Kafka:

1. **Partitioning is decided by the key**, and the ordering it creates cannot be
   recovered after the fact.
2. **The output satisfies the `raw-events` and `ingest-ledger` contracts** (both
   at v0).

The same run also supplies evidence for three of ING-01's open questions, so keep
the output.

## Before you start

```sh
make preflight          # RULE 3: ports 9000/9001/9092/8080 free
make up
```

Do **not** run `make tools` alongside it. The console is a second direct reader
of port 9000 (RULE 4). The script calls `POST /reset` itself (RULE 1).

Do not use `src/tools/loss-monitor/demo.sh` for this: it runs
`pkill -f emulator.py` and starts its own emulator, which collides with the
Compose one.

---

## 1/5 Partitioning is decided by the key, not by chance

```sh
docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 --topic raw-events
```

Expect three partitions in roughly a **4:3:3** ratio - ten devices hashed over
three partitions, with four of them landing on partition 0. A measured run gave
`4716 / 3536 / 3537`, which is exactly 4:3:3.

The script then shows where the next dozen lines off the wire landed, one record
at a time:

```
    Partition:1	Offset:4468	pulse-dev-004
    Partition:2	Offset:4469	pulse-dev-005
    Partition:1	Offset:4469	pulse-dev-006
    Partition:2	Offset:4470	pulse-dev-007
    Partition:0	Offset:5962	pulse-dev-008
    Partition:0	Offset:5963	pulse-dev-010
    Partition:0	Offset:5964	pulse-dev-001
    Partition:1	Offset:4470	pulse-dev-002
```

Each partition has its own independently advancing offset - three separate
sequences, not one. Then it reads each partition on its own and prints who owns
what:

```
    partition 0 (4 devices): pulse-dev-001 pulse-dev-003 pulse-dev-008 pulse-dev-010
    partition 1 (3 devices): pulse-dev-002 pulse-dev-004 pulse-dev-006
    partition 2 (3 devices): pulse-dev-005 pulse-dev-007 pulse-dev-009
```

That 4/3/3 roster is what produces the 4:3:3 offsets, and no device appears
twice. Read each partition separately with `--partition N --offset earliest`: a
`--from-beginning` consume with `--max-messages` drains one partition first and
shows a biased sample.

librdkafka's default partitioner is `consistent_random`, so a keyed message goes
to `CRC32(key) % partitions`. Note this differs from the Java client's murmur2:
before a second producer in another language writes to this topic (a Flink-side
DLQ replay, say), check that it hashes the same way, or one device's events will
split across partitions.

**Proves:** `contracts/raw-events.md#key`, including its Ordering paragraph.

> With a null key those three numbers would be near-equal and one device's
> events would scatter across all three partitions. Kafka only orders within a
> partition, so that ordering would be lost for good - no consumer could rebuild
> it. Partitioning needs no consumer: it was settled the moment the line was
> produced.

## 2/5 Every header the contract names, and nothing in the value

```sh
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic raw-events \
  --from-beginning --max-messages 3 --timeout-ms 20000 \
  --property print.headers=true --property print.key=true
```

Expect all six live headers, then the key, then the untouched line:

```
source_id:emu-1,run_id:warmup,connection_id:c-0001,origin:live,line_no:2,ingested_at:2026-10-16T10:48:01.801Z	pulse-dev-006	{"device_id": "pulse-dev-006", ...}
```

`flags` and `replay_of` are **absent**, not empty - consumers test for presence.

The script then injects 50 mixed corrupt events and finds the garbage line. It is
keyed to **its own device**, not to `unknown`, because the key comes from a byte
scan for `pulse-dev-[0-9]{3,}` over the whole line rather than from a literal
`"device_id"` lookup.

**Proves:** `contracts/raw-events.md#headers` and the `#key` fallback rule.

> All metadata rides on headers, and the value was not touched. Even a garbage
> line yields its device id by a byte scan, so it stays ordered in that device's
> partition and can be replayed later.

## 3/5 The value is still a valid event

```sh
pytest tests/smoke/test_stack.py \
  -k "satisfies_the_contract or lifecycle_is_in_the_ledger" -q
```

`test_a_real_message_off_the_wire_satisfies_the_contract` reads real bytes back
out of `raw-events`, `json.loads` them and validates against
`emulator/schema.json`, which is `additionalProperties: false`.

**Proves:** `contracts/raw-events.md#guarantees`, `emulator/schema.json`.

> This is why the metadata cannot go in the value: one extra field and the line
> stops being an event the rest of the pipeline recognises. That test is the
> guard on this decision.

## 4/5 The ledger is a timeline, not an event stream

```sh
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic ingest-ledger \
  --from-beginning --max-messages 10 --timeout-ms 15000
```

The script shows the **head** of the topic first - `connector_started` (carrying
the profile, seed and device count from `GET /status`) then `stream_connected`,
with `logged_at` rather than `ts`. Those two must stay first and adjacent,
because the smoke test reads only the first two records.

Then it restarts the emulator and shows the **tail**, which is what just
happened:

```
  stream_disconnected    2026-10-16T11:19:13.159Z  c-0005 socket closed by server
  stream_connected       2026-10-16T11:19:15.163Z  c-0006
```

The tail, not another `--from-beginning` window: this topic gains a few records
per run, so a head window stops showing the newest events after a couple of
runs. `connection_id` keeps climbing within one connector process, so the exact
numbers differ from run to run - what matters is that the reconnect got a new
one.

The script waits for `GET /status` to report `connected_clients == 1` before
moving on. Grepping the connector log for `disconnected:` is not enough: that
fires the instant the socket closes, which is the *start* of the restart, so the
next segment would poll a source that is still coming back.

**Proves:** `contracts/ingest-ledger.md` - one partition, key `source_id`,
`logged_at`, and the five event types ING-02 owns.

> This topic has one partition, so the order of the topic is the order of
> events. A seq gap across every device is either our outage or a source
> dropout, and only this timeline tells them apart - which is the precondition
> for M1, zero unexplained events.

## 5/5 Kafka can disappear without the connector being evicted

```sh
docker pause pulse-kafka
# poll GET /status for 30 s - never `docker compose exec` into a paused container
docker unpause pulse-kafka
```

Expect `connected_clients` to stay at **1** and `events_emitted` to keep rising
for the whole pause, then `raw-events` to jump once the broker is back, with no
`producer_drops` record.

At `normal-10` the 30 s pause buffers about 300 lines against a 200 000-message
queue, so there is no pressure here at all. That is the correct outcome and
should be said out loud: this shows the direction is right, not the capacity.

**Proves:** `contracts/source.md` "Rule: never block the reader", ADR-0001.

> Kafka was gone for 30 s and the emulator never saw us fall behind, because
> produce() is asynchronous, a full queue drops and accounts rather than
> stalling, and nothing ever blocks the socket thread. That is the whole reason
> the connector is thin.

---

## What this does not prove

- **T1.2** needs a 120 s pause and a zero-seq-gap check. This is 30 s.
- **T1.1** needs a 30-minute `soak-200` run with contiguous seq per device.
- **T1.8** needs ING-09's run start; every `run_id` here is `warmup`.
- **T1.6** (the 64 KB cap) is covered by `tests/unit/test_connector_framing.py`
  only, because the emulator cannot emit an over-long line.
- The `gap` record, `eviction_detected` and the 1 Hz `/status` watchdog are
  ING-03.

## Using the output as ING-01 evidence

| ING-01 open question | Evidence |
|---|---|
| Local queue full: spill or drop-and-count | Segment 5. `drops_total` stayed 0 with three orders of magnitude of headroom, so drop-and-count is a safe default at this rate. |
| Ledger event names and fields | Segment 4 shows the five implemented types and the `ts` to `logged_at` rename in situ. |
| Nullable headers: omit or send empty | Segment 2. `flags` is simply absent on a normal line. |

Segment 1 also exposes something the contract does not ask about:
**`connection_id` is only unique within one connector process.** Restart the
container and it starts again at `c-0001`. Reconciliation has to scope it by the
preceding `connector_started` in the single-partition ledger. Worth settling in
the same ING-01 PR.
