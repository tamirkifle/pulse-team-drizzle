# Ingestion

**Pod:** Ingestion. [docs/plan/tasks.md](../../docs/plan/tasks.md) lists the people, and [`.github/CODEOWNERS`](../../.github/CODEOWNERS) requests their reviews.

`connector.py` reads the emulator's TCP stream and produces every line to
`raw-events` unmutated, with the headers from `docs/contracts/raw-events.md`, and
records its own connection life in `ingest-ledger`
(`docs/contracts/ingest-ledger.md`). `validator/validator.py` reads `raw-events`
and splits it into `valid-events` and `dlq-events` — see
[`validator/README.md`](validator/README.md). `ingest_sink/ingest_sink.py` copies
`dlq-events` and `ingest-ledger` into the `dlq_events` and `ingest_ledger` tables, so
rejected lines and our own outages can be inspected in SQL. All three run from the shared
`pulse-py` image (`Dockerfile`, ADR-0004).

Three rules shape every line of it:

1. **No JSON parsing on the socket thread.** The emulator silently evicts a slow
   reader: the socket stays open and data simply stops. A thin reader cannot fall
   behind. Measured eviction: 84 s at `soak-200`, 3.6 s at 3.6k ev/s.
2. **Every connect and disconnect goes to `ingest-ledger`.** This is what lets a
   seq gap be attributed to *our* downtime instead of a source dropout.
3. **Raw lines reach `raw-events` unmutated.** A wrong validation rule can then be
   fixed and replayed rather than losing the window.

## What goes on a message

The value is the raw line, byte for byte, without the trailing `\n`. Nothing is
added to it: `emulator/schema.json` is `additionalProperties: false`, so a line
with an envelope wrapped around it is no longer a valid event. All metadata
travels as Kafka headers.

| Header | Value |
|---|---|
| `source_id` | `SOURCE_ID`, default `emu-1` |
| `run_id` | per line: the run the connector found for that line (`runs.py`, [Runs](../../docs/contracts/raw-events.md#runs)); `warmup` before the first run |
| `connection_id` | `c-<instance>-0001`, incremented per TCP connection, prefixed with the connector instance so it stays unique across restarts |
| `line_no` | position in its connection, from 1 |
| `ingested_at` | UTC with milliseconds, set when the line was framed |
| `origin` | `live` (`pulsectl dlq replay` sets `dlq_replay`, see [DLQ replay](#dlq-replay-ing-06)) |
| `flags` | `key_fallback`, `oversize` or `cut_at_disconnect`, comma-separated |

`replay_of` and an empty `flags` are omitted rather than sent empty, so consumers
test for presence instead of emptiness.

**The key** is the first `pulse-dev-[0-9]{3,}` match in the raw bytes, found by a
scan rather than a parse, so it also works on truncated JSON and on the
emulator's garbage line. With no match the key is `unknown` and `flags` carries
`key_fallback`.

## Policies

| Setting | Value | Why |
|---|---|---|
| `SILENCE_TIMEOUT_S` | 15 s | The read loop's backstop for silent eviction. Longer than one pass at `normal-10` (~1 s), shorter than the measured eviction time (84 s). The real detector is ING-03's 1 Hz `/status` watchdog at 2 s. |
| `MAX_LINE_BYTES` | 64 KB | Bounds memory per connection. An over-long line is emitted truncated with `oversize`, and the rest is discarded up to the next newline. |
| Local queue full | drop and count | Blocking the reader is what gets us evicted, so a line is dropped rather than stalled - but never silently: `drops_total` goes to `ingest-ledger` as `producer_drops`, rate-limited to one record per 5 s. The health view requires it to stay 0. |
| Producer | `acks=all`, `enable.idempotence=true`, `linger.ms=5` | `produce()` is asynchronous, so this adds no eviction risk. Idempotence stops a retry from double-writing a raw line, which keeps the count M1 reconciles against honest. |

## Running it

Inside Compose it needs nothing: `make up` builds and starts it. On the host,
against a Dockerized broker:

```sh
docker compose up -d --scale connector=0      # one reader only - see below
EMULATOR_HOST=localhost KAFKA_BOOTSTRAP=localhost:29092 \
  python -u src/ingestion/connector.py
```

Only one connector may run at a time. Every TCP client receives the *full*
stream, so a second reader produces a second copy of every line into
`raw-events` and lowers the emulator's ceiling.

## Tests

```sh
pytest tests/unit tests/contract      # no Docker needed
pytest tests/smoke                    # needs `make up`
```

`tests/unit/test_connector*.py` execute this module by path at collection time,
in an environment without `confluent-kafka`. So the `confluent_kafka` import
stays inside `producer()`, signal handlers are registered and `/metrics` is
served inside `main()`, and nothing runs at import time. The metric objects are
built at import, so `prometheus_client` is in `tests/requirements.txt`.

## Demo

`./demo.sh` walks a reviewer through what this produces, asserting one contract
clause per segment. [`DEMO.md`](DEMO.md) has the expected output and the talking
points.

## Runs (ING-09)

`runs.py` decides each line's run from three byte scans (`device_id`, `seq`, `ts`):
per device, `seq` falling while `ts` rises starts a run, and old-run late events keep
their run. The rule and its limits are in
[raw-events.md#runs](../../docs/contracts/raw-events.md#runs).

- **Start a run:** `make run-start PROFILE=soak-200` prints the new `run_id`
  (`pulsectl run start`; exit 1 if no `run_started` arrives within 30 s, 2 if Kafka or the
  emulator cannot be reached).
- **Restart:** the connector continues the last run in `ingest-ledger`, and starts a
  new one if the emulator's profile changed while it was down.
- **Check it:** `python -m pytest tests/smoke/test_run_boundaries.py -m smoke -s`
  with the stack up (T2.5, about a minute; `RUN_BOUNDARY_OLD_RUN_S=600` for T2.4).

## Metrics (ING-07)

The connector and the validator serve `GET /metrics` on port 8000 inside their
containers, with the names in [metrics.md](../../docs/contracts/metrics.md).
Prometheus scrapes them as the `connector` and `validator` jobs
(`infra/prometheus/prometheus.yml`). The healthchecks hit the same endpoint.

- **One registry per service** (`pulse_metrics.py`). The validator imports
  `connector.py`, so with the default registry it would also serve the connector's series.
- **`pulse_stage_delay_seconds{stage="ingest"}`** is `ingested_at − ts`. The `ts` comes
  from the byte scan `runs.py` already does, so the socket thread still parses no JSON.
  `stage="validate"` is `validated_at − ingested_at`, without replayed lines. A line with
  no readable `ts` is not timed. A negative delay counts as 0.
- **`pulse_connector_reconnects_total{reason}`** counts lost connections, not refused
  connects. A server close is `source_closed`, unless `/status` says `running: false`,
  which makes it `source_stopped`. Silence past `SILENCE_TIMEOUT_S` is `silent`. Anything
  else is `error`. `evicted` stays 0 until the ING-03 watchdog.
- **Check it:** `python -m pytest tests/smoke/test_metrics.py -m smoke` with the stack up.

## Watchdog and gaps (ING-03)

The ingest ledger is how reconciliation tells our outages from the source's
([ingest-ledger.md](../../docs/contracts/ingest-ledger.md)). The rules for the `gap`
record are in [ingest-ledger.md#gaps](../../docs/contracts/ingest-ledger.md#gaps).

- **Watchdog** (`watchdog.py`, its own thread): `GET /status` once a second. It writes
  `source_stopped`, `source_unreachable` (after 3 failed polls) and `source_running` on a
  change. When our connection's `connected_clients` falls, the read loop waits until it
  has been quiet for 2 s (the emulator still sends what it had queued for us), checks
  the source kept emitting, then writes `eviction_detected` and reconnects at once. The
  15 s silence check stays as a backstop.
- **Gaps** (`gaps.py`): 10 s after every reconnect, one `gap` record per run with each
  device's missing seqs. After a connector restart the first gap starts from the tail
  of `raw-events`.
- **Reconnect:** backoff 0.5 s doubling to 5 s; `stream_connected` on the first line,
  with `down_s` and the previous `reason`; the run is checked for an emulator restart
  or profile change made while we were away.
- **Check it:** `python -m pytest tests/smoke/test_watchdog.py -m smoke` with the stack up
  (T1.7 and T1.4, about 1.5 min). `WATCHDOG_T13=1` adds T1.3, a real eviction (about
  2 min on macOS, 4 on Linux).

## DLQ replay (ING-06)

F1 recovery ([ADR-0009](../../docs/decisions/adr/0009-dlq-replay-path.md)): fix the rule,
then re-publish the rejected lines to `raw-events`, where they go through the validator
again. The rules are in [dlq-events.md#replay](../../docs/contracts/dlq-events.md#replay).

1. **Fix the rule.** For a renamed field, add it to `validator/aliases.json` and raise
   `version`, for example
   `{"version": 1, "aliases": {"hr_bpm": "heart_rate_bpm", "spo2": "spo2_pct"}}`.
   The validator re-reads the file on the next replayed line, so there is no restart.
   Never edit `emulator/schema.json`. A script that edits the file and replays at once
   must first wait until the container sees the edit
   (`docker compose exec -T validator cat /app/validator-conf/aliases.json`): the bind
   mount takes from tens of milliseconds to a fraction of a second. A line replayed
   before that fails again, and `--retry` sends it once the map is in.
2. **Replay:** `make dlq-replay ARGS="--run <run_id> --reason missing_field"`
   (`pulsectl dlq replay`). Select by `--run`, `--reason`, `--since`/`--until`
   (on `ingested_at`), or several. `--dry-run` counts by reason and sends nothing.
3. **See it:** recovered events are in `telemetry` with `origin = 'dlq_replay'`. A line
   that fails again is a new `dlq_events` row whose `replay_of` is the row replayed.

- **Twice is safe.** A replayed row gets `replayed_at`, so it is not sent again. A line
  that fails again comes back as a new row (a failed replay: `origin = dlq_replay`,
  empty `replayed_at`), and replay leaves those out, so a second replay sends nothing.
  `--retry` includes them, after a second rule fix.
- **`replayed_at` is set after Kafka acknowledges the line.** A crash in between
  sends the row again next time, which the upsert makes harmless. A failed delivery
  leaves its rows unmarked and exits 1: run it again.
- **Exit codes:** 0 done (also with nothing to send), 1 a delivery failed, 2 bad usage
  or Kafka or Postgres not reachable.
- **Check it:** `python -m pytest tests/smoke/test_dlq_replay.py -m smoke -s` with the
  stack up (T2.8). It writes the rename into `aliases.json` and restores it afterwards.
