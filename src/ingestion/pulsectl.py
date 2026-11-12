#!/usr/bin/env python3
"""
pulsectl - operator commands for Pulse (Ingestion pod).

  pulsectl run start --profile soak-200 [--timeout 30]
  pulsectl dlq replay --run RUN_ID [--reason CODE] [--since TS] [--until TS] [--retry] [--dry-run]

run start (ING-09, contracts/raw-events.md#runs): calls the emulator's
POST /profile, then waits for the connector's run_started in ingest-ledger and
prints the new run_id. The connector finds the run in the stream and mints the
id; this command only starts it and reports it.
Exit codes: 0 run started, 1 no run_started in time, 2 bad usage, Kafka not
reachable, or the POST /profile call failed.

dlq replay (ING-06, ADR-0009, contracts/dlq-events.md#rules): re-publishes the
exact bytes of the selected dlq_events rows to raw-events, with origin=dlq_replay
and replay_of=<dlq_id>, and sets replayed_at on each row Kafka acknowledged.
Exit codes: 0 done (also when nothing matched), 1 a delivery failed (those rows
stay unmarked; run it again), 2 bad usage, or Kafka or Postgres not reachable.
"""
import argparse, base64, binascii, collections, json, os, secrets, sys, time, urllib.request

EMU_HOST  = os.getenv("EMULATOR_HOST", "localhost")
CTRL_PORT = int(os.getenv("EMULATOR_CONTROL_PORT", "9001"))
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
LEDGER    = os.getenv("LEDGER_TOPIC", "ingest-ledger")
SOURCE_ID = os.getenv("SOURCE_ID", "emu-1")


def _consumer():
    from confluent_kafka import Consumer
    return Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"pulsectl-{os.getpid()}",
                     "enable.auto.commit": False})


def ledger_end():
    """The ingest-ledger offset after the last record now in the topic."""
    from confluent_kafka import TopicPartition
    c = _consumer()
    try:
        return c.get_watermark_offsets(TopicPartition(LEDGER, 0), timeout=10)[1]
    finally:
        c.close()


def ledger_from(offset, timeout_s):
    """Yield ingest-ledger records from offset on, until timeout_s passes."""
    from confluent_kafka import TopicPartition
    c = _consumer()
    try:
        c.assign([TopicPartition(LEDGER, 0, offset)])
        deadline = time.time() + timeout_s
        while time.time() < deadline:
            msg = c.poll(0.5)
            if msg is None or msg.error():
                continue
            try:
                yield json.loads(msg.value())
            except ValueError:
                pass
    finally:
        c.close()


def post_profile(name):
    req = urllib.request.Request(f"http://{EMU_HOST}:{CTRL_PORT}/profile",
                                 json.dumps({"preset": name}).encode(),
                                 {"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=10) as r:
        body = json.load(r)
    if not body.get("ok"):
        raise RuntimeError(f"emulator answered {body}")


def wait_for_run_started(records, source_id):
    """The first run_started for source_id found in the stream (cause seq_reset),
    or None. A restart_check run_started is a connector restart in the same
    window, not the run this POST started."""
    for rec in records:
        if (rec.get("event") == "run_started" and rec.get("source_id") == source_id
                and rec.get("cause") == "seq_reset"):
            return rec
    return None


def run_start(profile, timeout_s):
    try:
        offset = ledger_end()           # before the call, so the new run_started is after it
    except Exception as e:
        print(f"cannot read ingest-ledger at {BOOTSTRAP}: {e}; profile not changed", file=sys.stderr)
        return 2
    try:
        post_profile(profile)
    except Exception as e:
        print(f"POST /profile failed: {e}", file=sys.stderr)
        return 2
    try:
        rec = wait_for_run_started(ledger_from(offset, timeout_s), SOURCE_ID)
    except Exception as e:
        print(f"the profile was applied, but reading ingest-ledger failed: {e}; "
              f"check the connector log for run_started", file=sys.stderr)
        return 2
    if rec is None:
        print(f"no run_started within {timeout_s:g} s: is the connector running?", file=sys.stderr)
        return 1
    print(rec["run_id"])
    return 0


# ------------------------------------------------------------------ dlq replay

RAW_TOPIC    = os.getenv("RAW_TOPIC", "raw-events")
REPLAY_BATCH = 500                      # rows per transaction: locked, sent, marked
SEND_TIMEOUT_S = 30                     # message.timeout.ms; flush waits a little longer

# The selection, as WHERE clauses on dlq_events d. Always applied:
ALWAYS = [
    "d.replayed_at IS NULL",
    # a failed replay already exists for this row: after `make db-reset` refills the
    # table from Kafka, replayed_at is empty again, and this keeps the chain from forking
    "NOT EXISTS (SELECT 1 FROM dlq_events c WHERE c.replay_of = d.dlq_id)",
    # never this invocation's own failures, which reach the table while it runs (--retry)
    "d.connection_id <> %(connection_id)s",
]
# Without --retry: a row that is itself a failed replay is not sent again, so a
# second replay re-sends nothing (ADR-0009). --retry is for a second rule fix.
NOT_A_REPLAY = "d.origin <> 'dlq_replay'"


class Unreachable(Exception):
    """Kafka or Postgres cannot be reached, or refused the selection."""


def replay_connection_id(now=None):
    """One per invocation (dlq-events.md): unique without a counter, so it survives
    `make db-reset`, which would restart a counter while Kafka keeps the old ids."""
    t = time.gmtime(time.time() if now is None else now)
    return "replay-%s-%s" % (time.strftime("%Y%m%d-%H%M", t), secrets.token_hex(3))


def selection(args, connection_id):
    """(where, params) for the rows this invocation may replay."""
    where, params = list(ALWAYS), {"connection_id": connection_id}
    if not args.retry:
        where.append(NOT_A_REPLAY)
    for name, clause in (("run", "d.run_id = %(run)s"),
                         ("reason", "d.reason_code = %(reason)s"),
                         ("since", "d.ingested_at >= %(since)s::timestamptz"),
                         ("until", "d.ingested_at < %(until)s::timestamptz")):
        value = getattr(args, name)
        if value is not None:
            where.append(clause)
            params[name] = value
    return " AND ".join(where), params


# ingested_at goes back on the message exactly as the connector wrote it
_ROW_SQL = """
SELECT d.dlq_id, d.raw_line_b64, d.source_id, d.run_id,
       to_char(d.ingested_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"') AS ingested_at,
       d.flags, d.reason_code
FROM dlq_events d
WHERE {where}
ORDER BY d.ingested_at, d.dlq_id
LIMIT {limit}
FOR UPDATE OF d SKIP LOCKED"""

_COUNT_SQL = """
SELECT d.reason_code, count(*) FROM dlq_events d WHERE {where}
GROUP BY d.reason_code ORDER BY 2 DESC, 1"""


class Store:
    """dlq_events in Postgres. libpq reads PGHOST, PGPORT, PGUSER, PGPASSWORD and
    PGDATABASE; the defaults match docker-compose.yml from the host."""

    def __init__(self, conn):
        self.conn = conn

    @classmethod
    def connect(cls):
        import psycopg
        return cls(psycopg.connect(
            host=os.getenv("PGHOST", "localhost"), port=os.getenv("PGPORT", "5432"),
            dbname=os.getenv("PGDATABASE", "pulse"), user=os.getenv("PGUSER", "pulse"),
            password=os.getenv("PGPASSWORD", os.getenv("POSTGRES_PASSWORD", "pulse")),
            autocommit=True, connect_timeout=5, application_name="pulsectl-dlq-replay"))

    def transaction(self):
        return self.conn.transaction()

    def lock_batch(self, where, params, limit):
        """Rows to replay, locked until the transaction ends; rows another
        replay holds are skipped, so two operators never send the same row."""
        from psycopg.rows import dict_row
        with self.conn.cursor(row_factory=dict_row) as cur:
            cur.execute(_ROW_SQL.format(where=where, limit=int(limit)), params)
            return cur.fetchall()

    def mark(self, dlq_ids):
        with self.conn.cursor() as cur:
            cur.execute("UPDATE dlq_events SET replayed_at = now() WHERE dlq_id = ANY(%s)",
                        (list(dlq_ids),))

    def counts(self, where, params):
        with self.conn.cursor() as cur:
            cur.execute(_COUNT_SQL.format(where=where), params)
            return cur.fetchall()

    def close(self):
        self.conn.close()


def replay_producer():
    """raw-events producer settings (raw-events.md#topic), with a bounded send time
    so a Kafka outage ends the batch instead of holding its row locks."""
    from confluent_kafka import KafkaException, Producer
    p = Producer({"bootstrap.servers": BOOTSTRAP, "linger.ms": 5, "acks": "all",
                  "enable.idempotence": True, "message.timeout.ms": SEND_TIMEOUT_S * 1000,
                  "client.id": f"pulsectl-replay-{os.getpid()}"})
    try:
        p.list_topics(RAW_TOPIC, timeout=10)
    except KafkaException as e:
        raise Unreachable(f"cannot reach Kafka at {BOOTSTRAP}: {e}") from None
    return p


def replay_message(row, connection_id, line_no):
    """(key, value, headers) for one row (raw-events.md#headers). The value is the
    original bytes; the key is the same byte scan the connector keys on, so the
    line lands in its device's partition. source_id, run_id, ingested_at and
    flags are the original line's: the event belongs to its run, and flags
    describe the bytes."""
    from connector import device_of, key_for
    value = base64.b64decode(row["raw_line_b64"], validate=True)
    key, _ = key_for(device_of(value))
    headers = [("source_id", row["source_id"].encode()),
               ("run_id", row["run_id"].encode()),
               ("connection_id", connection_id.encode()),
               ("line_no", b"%d" % line_no),
               ("ingested_at", row["ingested_at"].encode()),
               ("origin", b"dlq_replay"),
               ("replay_of", row["dlq_id"].encode())]
    if row["flags"]:
        headers.append(("flags", row["flags"].encode()))
    return key, value, headers


def send_batch(producer, rows, connection_id, first_line_no):
    """(delivered, failed, unsendable) dlq_ids. A row counts as delivered only on
    Kafka's acknowledgement; anything else, including a flush timeout, is failed.
    Unsendable rows have bytes that cannot be decoded: no retry will help them."""
    from confluent_kafka import KafkaException
    delivered, failed, unsendable = [], [], []

    def report(dlq_id):
        def on_delivery(err, msg):
            (failed if err is not None else delivered).append(dlq_id)
        return on_delivery

    for i, row in enumerate(rows):
        try:
            key, value, headers = replay_message(row, connection_id, first_line_no + i)
        except (binascii.Error, ValueError) as e:
            print(f"  {row['dlq_id']}: raw_line_b64 cannot be decoded ({e})", file=sys.stderr)
            unsendable.append(row["dlq_id"])
            continue
        try:
            producer.produce(RAW_TOPIC, key=key, value=value, headers=headers,
                             on_delivery=report(row["dlq_id"]))
        except (BufferError, KafkaException) as e:
            print(f"  {row['dlq_id']}: not sent ({e})", file=sys.stderr)
            failed.append(row["dlq_id"])
        producer.poll(0)
    producer.flush(SEND_TIMEOUT_S + 5)
    seen = set(delivered) | set(failed) | set(unsendable)
    failed += [r["dlq_id"] for r in rows if r["dlq_id"] not in seen]   # no report in time
    return delivered, failed, unsendable


def replay(store, make_producer, args, connection_id, out=print):
    """Lock a batch, send it, mark what Kafka acknowledged, commit; repeat until
    nothing matches. Marking after delivery means a crash re-sends (harmless:
    ADR-0002's upsert) rather than losing a replay. A batch with a failure stops
    the run: its failed rows stay unmarked, and the next batch would pick them up again.
    An unsendable row is left unmarked and skipped for the rest of the run."""
    where, params = selection(args, connection_id)
    if args.dry_run:
        rows = store.counts(where, params)
        out(f"dry run: {sum(n for _, n in rows)} rows would be replayed")
        for reason, n in rows:
            out(f"  {reason:<15} {n:>7}")
        return 0
    producer = make_producer()
    by_reason, line_no, sent, failed, skip = collections.Counter(), 1, 0, [], []
    while not failed:
        w, p = ((where, params) if not skip else
                (where + " AND NOT (d.dlq_id = ANY(%(skip)s))", dict(params, skip=skip)))
        with store.transaction():
            rows = store.lock_batch(w, p, REPLAY_BATCH)
            if not rows:
                break
            delivered, failed, unsendable = send_batch(producer, rows, connection_id, line_no)
            if delivered:
                store.mark(delivered)
        skip += unsendable
        line_no += len(rows)
        sent += len(delivered)
        ok = set(delivered)
        by_reason.update(r["reason_code"] for r in rows if r["dlq_id"] in ok)
    out(f"{connection_id}: replayed {sent} rows to {RAW_TOPIC}")
    for reason, n in by_reason.most_common():
        out(f"  {reason:<15} {n:>7}")
    if failed:
        out(f"{len(failed)} rows not delivered and left unmarked, e.g. {failed[0]}; run it again")
        return 1
    if skip:
        out(f"{len(skip)} rows could not be decoded and were left unmarked, e.g. {skip[0]}")
        return 1
    return 0


def dlq_replay(args):
    import psycopg
    connection_id = replay_connection_id()
    try:
        store = Store.connect()
    except psycopg.Error as e:
        print(f"cannot reach Postgres: {e}", file=sys.stderr)
        return 2
    try:
        return replay(store, replay_producer, args, connection_id)
    except Unreachable as e:
        print(e, file=sys.stderr)
        return 2
    except psycopg.Error as e:              # e.g. a --since Postgres cannot read as a time
        print(f"Postgres refused the selection: {e}", file=sys.stderr)
        return 2
    finally:
        store.close()


def main(argv=None):
    ap = argparse.ArgumentParser(prog="pulsectl")
    sub = ap.add_subparsers(dest="cmd", required=True)
    run = sub.add_parser("run").add_subparsers(dest="action", required=True)
    start = run.add_parser("start", help="POST /profile and wait for the new run_id")
    start.add_argument("--profile", required=True, help="emulator preset, e.g. soak-200")
    # a profile change waits for the current pass, and a rate-0 profile was
    # followed by 10 s with no events (docs/emulator-behaviour.md)
    start.add_argument("--timeout", type=float, default=30.0, help="seconds to wait (default 30)")

    dlq = sub.add_parser("dlq").add_subparsers(dest="action", required=True)
    rp = dlq.add_parser("replay", help="re-publish DLQ rows to raw-events (ADR-0009)",
                        description="Selects dlq_events rows whose replayed_at is empty, by run, "
                                    "reason or time, and re-publishes their exact bytes.")
    rp.add_argument("--run", help="run_id")
    rp.add_argument("--reason", help="reason_code, e.g. missing_field")
    rp.add_argument("--since", help="ingested_at at or after this time, e.g. 2026-11-07T18:00Z")
    rp.add_argument("--until", help="ingested_at before this time")
    rp.add_argument("--retry", action="store_true",
                    help="also rows that are failed replays (after a second rule fix)")
    rp.add_argument("--dry-run", action="store_true", help="count by reason; send nothing")

    args = ap.parse_args(argv)
    if args.cmd == "run":
        return run_start(args.profile, args.timeout)
    if not any(getattr(args, k) is not None for k in ("run", "reason", "since", "until")):
        rp.error("select rows with at least one of --run, --reason, --since, --until")
    return dlq_replay(args)


if __name__ == "__main__":
    sys.exit(main())
