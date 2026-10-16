# Ingestion

**Pod:** Ingestion. [docs/plan/tasks.md](../../docs/plan/tasks.md) lists the people, and [`.github/CODEOWNERS`](../../.github/CODEOWNERS) requests their reviews.

`connector.py` is a **placeholder**. It connects, reads lines, and produces them
to `raw-events` with `device_id` as the key. Replace the marked `TODO` sections.

Three rules it already follows that should survive the rewrite:

1. **No JSON parsing on the socket thread.** The emulator silently evicts a slow
   reader: the socket stays open and data simply stops. A thin reader cannot fall
   behind. Measured eviction: 84 s at `soak-200`, 3.6 s at 3.6k ev/s.
2. **Every connect and disconnect goes to `ingest-ledger`.** This is what lets a
   seq gap be attributed to *our* downtime instead of a source dropout.
3. **Raw lines reach `raw-events` unmutated.** A wrong validation rule can then be
   fixed and replayed rather than losing the window.

The connector also treats *no data for 15 s* as a disconnect, because eviction
does not close the socket.
