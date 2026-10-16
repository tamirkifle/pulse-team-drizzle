# Emulator behaviour

What we know about the partner's emulator, the source of every event. It is a black
box: everything here was observed from outside, through TCP 9000, HTTP 9001, the
vendored [README](../emulator/README.md), [data dictionary](../emulator/DATA_DICTIONARY.md)
and [`schema.json`](../emulator/schema.json), and the control record. Nothing comes
from reading `emulator.py`.

Numbers are not repeated here. Each claim links to its row in
[benchmarks](benchmarks.md#tests). The emulator is frozen until Dec 8
([L-emulator](decisions/log.md)), so this file should not need to change before then.

## Documented failure modes

These come from the emulator's README. Each injected failure is also written to the
control record (`control-record.jsonl`), which is the ground truth.

| Mode | What happens | Defaults |
|---|---|---|
| `dropout` | One device sends nothing for a window. Its `seq` keeps counting, so a dropout shows as a seq gap. | 10 s, random device |
| `corrupt` | A line is replaced by invalid JSON (truncated or garbage), or by valid JSON holding an impossible value (for example 9999, −50, 1e9) | 5 events, `mixed` |
| `late` | Events are held back and arrive out of order, keeping their original `ts` and `seq` | 10 events, 5 s |
| `schema-change` | `heart_rate_bpm` is renamed to `hr_bpm` and `spo2_pct` to `spo2` for a window. The old names disappear, and the change then reverts on its own. | 15 s |
| `combined` | All four at once | Not documented. Observed: a 12 s dropout, 6 corrupt, 8 late at 4 s, a 10 s rename ([T37](benchmarks.md#tests)) |

## Silent eviction

A reader that falls behind is dropped **without the socket closing**. The backlog
drains, and then no data arrives at all, ever. `/status` `connected_clients` falls,
but the reader's socket still looks open.

- The time to eviction depends on how much the emulator holds for that reader and
  how far behind the reader falls: t ≈ held ÷ (R − r), for a reader that reads r of
  R ev/s. At `soak-200`, a fully stalled reader is evicted after about 84 s on macOS
  and about 178 s on Linux ([T30](benchmarks.md#tests), [T31](benchmarks.md#tests),
  [T32](benchmarks.md#tests)).
- A reader that is only slow, not stalled, falls further and further behind
  ([T03](benchmarks.md#tests), [T12](benchmarks.md#tests)). Its backlog below the
  eviction limit is delayed, not lost.
- One stalled reader does not affect another ([T33](benchmarks.md#tests)).
- Silence at the source cannot cause an eviction, because fewer events arrive, not
  more.

This is why the connector must never block on anything downstream, and why a
watchdog has to notice "connected but silent" ([ADR-0001](decisions/adr/0001-ingest-boundary.md)).

## No resend

Events sent while we are disconnected never come back. A 5 s disconnect at
`soak-200` loses every event in that window ([T02](benchmarks.md#tests),
[T11](benchmarks.md#tests), [T19](benchmarks.md#tests)). A reconnect gap is real
loss, so the ingest ledger has to label it as ours.

Every reader receives the full stream. One stream cannot be split across readers,
and each extra direct reader lowers the emulator's ceiling
([T28](benchmarks.md#tests), [T29](benchmarks.md#tests)). Only the connector reads
the emulator ([ADR-0006](decisions/adr/0006-stream-processing-stack.md)).

## Warm-up and run start

- The emulator streams from launch, whether or not anyone is connected. Events sent
  before we connect are gone ([T07](benchmarks.md#tests), [T17](benchmarks.md#tests)).
- `POST /profile` resets every device to `seq` 1, even when the preset does not
  change. That makes it the run boundary, and anything before it is warm-up
  ([ADR-0002](decisions/adr/0002-correctness-model.md)). Never call it during a run.
- A profile change is not instant. After one, a few old-run events (with old `seq`
  values) still arrived after the new fleet had started at seq 1. After a rate-0
  profile, a later profile produced no events for 10 s ([T07](benchmarks.md#tests),
  [T35](benchmarks.md#tests)).
- A seeded restart (`--seed`) replays identical values for the same (device, seq).
  So (device, seq) alone is not a unique key across runs; the run must be part of
  the identity ([T07](benchmarks.md#tests)).
- `POST /profile {"device_count": 0}` stops the output but keeps one CPU core busy
  ([T35](benchmarks.md#tests)). We do not use it.

## Control-record timing

- The control record's window times are approximate. `schema_reverted` is logged
  about one device cycle after the last renamed event ([T13](benchmarks.md#tests),
  [T38](benchmarks.md#tests)). Treat every window end time as an upper bound.
- `first_missing_seq` and `last_missing_seq` for a dropout are exact. A dropout's seq
  gap is **not** window × rate, so always use those two fields
  ([T16](benchmarks.md#tests), [T39](benchmarks.md#tests)).
- Rule: classify every event by its own fields and match it by (device, seq). Use
  the window times only as a cross-check.

## Injected failures in practice

- **Malformed lines contain the device id as text**, in every run we checked. That
  includes truncated JSON (`{"device_id": "pulse-dev-006", "ts":`) and the garbage
  line (`NOT-JSON{{{[garbage line from device pulse-dev-002`). A byte scan can still
  attribute them to a device ([T08](benchmarks.md#tests),
  [T37](benchmarks.md#tests); [L-keys](decisions/log.md)).
- **A corrupt event replaces a real one.** Its `seq` is used up, so it leaves a
  one-event gap for that device, recorded as `seq_replaced` in the control record
  ([T08](benchmarks.md#tests)).
- **Late and corrupt events skip the rename.** Inside a schema-change window they
  still carry the old field names. So the schema version is a property of each
  event, not of a time window ([T37](benchmarks.md#tests),
  [T38](benchmarks.md#tests)).
- **Late events** arrive 4–8 s late under the defaults, inside our 10 s bound
  ([T15](benchmarks.md#tests), [T23](benchmarks.md#tests),
  [T37](benchmarks.md#tests)).
- **Dropout silence lasts longer than the nominal window** (11–14 s for a nominal
  10 s) ([T16](benchmarks.md#tests)).
- **A large inject count is spread over time, not applied at once.** Late and
  corrupt injects never take the same event, and never take an event from a
  silenced device ([T39](benchmarks.md#tests)).
- **`/status` `active_failures` never clears for `late` or `corrupt`.** Health checks
  must use our own data plus `late_buffered` and `silenced_devices`, which are
  accurate ([T38](benchmarks.md#tests)).
- **Injected failures do not drain when a client disconnects.** Run
  `POST /reset` before every measured run ([runbook](runbook.md)).
- With `combined`, every missing seq was explained in every run
  ([T37](benchmarks.md#tests)).

## Resolved

- **Device ids above 999.** With more than 999 devices, ids such as `pulse-dev-1000`
  broke the old `schema.json` pattern, which allowed exactly 3 digits (`{3}`, now `{3,}`). Rahul fixed the schema on Oct 15. Ids past 999 are now
  valid, and load tests above 999 devices are allowed ([L-ids](decisions/log.md)).

## Rates and ceilings

- **Delivered rates.** The emulator always delivers less than its nominal rate. At
  `soak-200` we plan against ≈143 ev/s ([L-rate](decisions/log.md)). The delivered
  rate depends on the host: about 158 ev/s native on macOS, 144 in Docker, and 185
  on the Linux node ([T01](benchmarks.md#tests), [T10](benchmarks.md#tests),
  [T24](benchmarks.md#tests), [T40](benchmarks.md#tests)).
- **Docker Desktop ceiling.** Inside Docker Desktop the emulator tops out near
  880 ev/s at any CPU limit. The VM's kernel has no high-resolution timers, and short
  sleeps there round up to 1 ms. Scaling out across several containers is linear
  ([T25](benchmarks.md#tests), [T26](benchmarks.md#tests)). Our workload of
  ≈143 ev/s is far below this ceiling.
- **Watchdog cost.** Polling `GET /status` at 1–10 Hz has no visible cost, so a
  watchdog at 1 Hz is safe ([T36](benchmarks.md#tests)).

## Design insights

1. The TCP source cannot be replayed, so raw events land in a durable log before any
   heavy work.
2. Silent eviction means the read loop must never block, and a watchdog must catch
   "connected but no data".
3. The live view cannot wait for watermarks: a window plus the lateness bound is
   longer than the 5 s budget.
4. Grafana's default 5 s minimum refresh uses the whole 5 s p95 budget on its own,
   so the live view refreshes every 1 s.
5. Exactly-once Kafka sinks commit only at checkpoints. We prefer at-least-once
   delivery with an idempotent upsert keyed by (source, run, device, seq).
6. A 15 s schema change is about 2.8k DLQ events at `soak-200`. At real scale, a
   schema registry with compatibility rules would replace "DLQ everything".
7. Per-device metric labels are fine at 200 devices but would break Prometheus at
   100k+, so per-device data stays in the database.
8. Kafka retention is a real decision even on a laptop: 200 ev/s × 193 B × 7 days is
   about 23 GB of raw data.
