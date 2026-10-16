# Processing

**Owner:** Garima Daryani, Yiting Chen · **Backup:** Richa, Chih-Liang

Flink job reading `valid-events`: event-time windows, late-event flagging,
deduplication, and an idempotent upsert into TimescaleDB.
Spark runs the same rule on the same input for the comparison slice only.

Not started. See the correctness model in [Decisions](../../docs/architecture/README.md#decisions).
