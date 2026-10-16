# ADR-0001: Ingest boundary

## Status

Accepted · partner 2026-10-12, 2026-10-15

Deciders: Tamir Yirga, Chih-Liang Wang · Date: 2026-10-12

## Context

The emulator is the only source, and three facts about it shape the boundary:

- **Silent eviction.** The emulator drops a reader that falls behind without closing
  the socket. From then on no data arrives, ever
  ([emulator behaviour](../../emulator-behaviour.md#silent-eviction)).
- **No resend.** Whatever we miss while slow or disconnected is gone
  ([no resend](../../emulator-behaviour.md#no-resend)).
- **Bad lines share the stream.** Malformed lines and schema changes arrive on the
  same socket as good events.

FR1 asks for reconnect, buffering, back-pressure and ordering. M1 asks that nothing
be lost without a record ([requirements](../../requirements.md#metrics)).

## Options

1. **The connector parses, validates and routes directly** to valid or DLQ outputs.
   Rejected. JSON parsing and validation run on the read path, so any slowdown
   downstream (a slow broker, a slow rule) slows the reader, which leads to eviction.
   A wrong rule also loses data, because nothing raw is kept.
2. **A thin connector, a durable `raw-events` topic, and a separate validator.**
   Chosen.
3. **No broker; the connector writes straight to the database.** Rejected. A
   restarting or slow database stalls the reader, and there is nothing to replay
   from.
4. **Kafka Connect plus an object-store archive.** Rejected. More moving parts, and
   no requirement asks for them.

## Decision

- **The connector does no JSON parsing on the read path.** It frames lines on `\n`.
  It takes the Kafka key from a byte scan ([L-keys](../log.md)). It produces every
  raw line to `raw-events` unchanged, with headers.
- **The producer never blocks the read loop.** `produce()` is asynchronous. If the
  local queue is full, the connector writes a record of it. It never stalls.
- **A watchdog thread** polls `GET /status` once per second. It treats a falling
  `connected_clients` count, or sustained silence while the source runs, as a
  disconnect, and then reconnects.
- **Every connect, disconnect, eviction and gap goes to the `ingest-ledger`
  topic.** A `seq` gap can then be attributed to our downtime (outcome O5 in
  [ADR-0002](0002-correctness-model.md)) and kept separate from source dropouts.
- **Validation is a separate service** that reads `raw-events` and writes
  `valid-events` and `dlq-events` ([ADR-0004](0004-ingestion-stack.md)).
- **Only the connector reads the emulator.** Every other consumer reads Kafka.

## Consequences

- A wrong validation rule can be fixed and the raw lines replayed, without
  restarting ingest ([ADR-0009](0009-dlq-replay-path.md)).
- There is one more service, and one more Kafka hop of a few milliseconds.
- Two parameters stay open inside this boundary. Their contracts own them:
  - **Silence threshold.** Before the connector treats silence as a disconnect: 15 s
    in the boilerplate, 5 s in the Gate 1 demo, 2 s in the design notes. See
    [raw-events contract](../../contracts/raw-events.md).
  - **Full local queue.** Spill to disk, or drop and count (`producer_drops` in the
    ledger).

## Evidence

- **Time to eviction under a full stall.** At `soak-200`: 84.3 s on macOS and
  177.8 s on Linux. At 3,621 ev/s it falls to 3.6 s
  ([T30](../../benchmarks.md#tests), [T31](../../benchmarks.md#tests),
  [T32](../../benchmarks.md#tests)).
- **Reconnect loss.** A 5 s reconnect loses 935 events at 187 ev/s
  ([T11](../../benchmarks.md#tests)).
- **Parsing cost.** `json.loads` plus validation costs 3.3 µs per event in CPython
  ([T27](../../benchmarks.md#tests)). It is cheap, but it still belongs off the read
  path.
- **Watchdog cost.** Polling `/status` at 1–10 Hz has no visible cost
  ([T36](../../benchmarks.md#tests)).
- **Stall isolation.** One stalled reader does not affect another
  ([T33](../../benchmarks.md#tests)).
- **Partner confirmation (Oct 15).** The eviction observations are accurate, and the
  watchdog is the right response ([meeting note](../../meetings/2026-10-15-partner-reply.md)).

## Revisit when

- An eviction happens at `soak-200` during a 30-min run, or
- the connector uses more than 50 % of its 1-CPU limit.
