#!/usr/bin/env python3
"""
Pulse ingest sink - Ingestion pod (ING-05).
Copies dlq-events into the dlq_events table and ingest-ledger into ingest_ledger,
so rejected lines and our own outages can be inspected in SQL.
Contracts: docs/contracts/dlq-events.md, docs/contracts/ingest-ledger.md,
docs/contracts/database.md

Design rules:
  1. Offsets are committed only after the batch is in the database, so a crash
     re-reads the batch; it never loses a message.
  2. Both inserts are ON CONFLICT DO NOTHING, so a re-read is a no-op. Not an
     upsert: replay sets dlq_events.replayed_at, and a rewrite must not clear it.
  3. Every start reads both topics from the beginning. After `make db-reset` the
     table is empty but Kafka (and this group's offsets) are not; rule 2 makes the
     full re-read safe, and both topics keep less than the tables do.
  4. A message that cannot become a row is logged and counted, then committed past.
     One bad record must not stop the sink. A row Postgres rejects is found by
     retrying the batch row by row; only that row is skipped.
"""
import json, os, signal, threading, time

import psycopg
from psycopg.types.json import Jsonb

BOOTSTRAP    = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
DLQ_TOPIC    = os.getenv("DLQ_TOPIC", "dlq-events")
LEDGER_TOPIC = os.getenv("LEDGER_TOPIC", "ingest-ledger")
GROUP_ID     = os.getenv("GROUP_ID", "pulse-ingest-sink")
METRICS_PORT = int(os.getenv("METRICS_PORT", "8000"))
FLUSH_N      = int(os.getenv("FLUSH_N", "500"))
FLUSH_S      = float(os.getenv("FLUSH_S", "1"))
RETRY_MAX_S  = 5.0

STATS = {"dlq_events": 0, "ingest_ledger": 0, "skipped": 0, "rejected": 0}
_STOP = threading.Event()

DLQ_COLUMNS = ("dlq_id", "source_id", "run_id", "device_id", "seq", "reason_code", "rule",
               "detail", "raw_line", "raw_line_b64", "origin", "replay_of", "flags",
               "contract_version", "connection_id", "line_no", "ingested_at", "validated_at")
DLQ_REQUIRED = ("dlq_id", "source_id", "run_id", "reason_code", "rule", "detail", "raw_line",
                "raw_line_b64", "origin", "contract_version", "connection_id", "line_no",
                "ingested_at", "validated_at")
LEDGER_COLUMNS = ("source_id", "run_id", "event", "logged_at", "connection_id", "payload")
LEDGER_REQUIRED = ("source_id", "run_id", "event", "logged_at")

INT_MIN, INT_MAX = -2**31, 2**31 - 1     # Postgres integer

SQL = {
    "dlq_events": "INSERT INTO dlq_events (%s) VALUES (%s) ON CONFLICT (dlq_id) DO NOTHING"
                  % (", ".join(DLQ_COLUMNS), ", ".join(["%s"] * len(DLQ_COLUMNS))),
    "ingest_ledger": "INSERT INTO ingest_ledger (%s) VALUES (%s) "
                     "ON CONFLICT ON CONSTRAINT ingest_ledger_key DO NOTHING"
                     % (", ".join(LEDGER_COLUMNS), ", ".join(["%s"] * len(LEDGER_COLUMNS))),
}


class Skip(Exception):
    """This message cannot become a row."""


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


# ------------------------------------------------------------- message -> row

def _no_nul(v):
    """Postgres text and jsonb refuse NUL. raw_line_b64 keeps the exact bytes."""
    if isinstance(v, str):
        return v.replace("\x00", "�")
    if isinstance(v, list):
        return [_no_nul(x) for x in v]
    if isinstance(v, dict):
        return {_no_nul(k): _no_nul(x) for k, x in v.items()}
    return v


def _object(value: bytes) -> dict:
    try:
        obj = json.loads(value)
    except (ValueError, TypeError) as e:
        raise Skip(f"not JSON: {e}") from None
    if not isinstance(obj, dict):
        raise Skip(f"not a JSON object: {type(obj).__name__}")
    return _no_nul(obj)


def _require(obj, fields):
    missing = [f for f in fields if obj.get(f) is None]
    if missing:
        raise Skip("missing " + ", ".join(missing))


def _int_or_none(v):
    if isinstance(v, bool) or not isinstance(v, int) or not INT_MIN <= v <= INT_MAX:
        return None
    return v


def dlq_row(value: bytes) -> tuple:
    obj = _object(value)
    _require(obj, DLQ_REQUIRED)
    if _int_or_none(obj["line_no"]) is None:
        raise Skip(f"line_no is not an integer: {obj['line_no']!r}")
    if not isinstance(obj["detail"], list):
        raise Skip("detail is not a list")
    row = dict(obj, seq=_int_or_none(obj.get("seq")), detail=Jsonb(obj["detail"]))
    return tuple(row.get(c) for c in DLQ_COLUMNS)


def ledger_row(value: bytes) -> tuple:
    obj = _object(value)
    _require(obj, LEDGER_REQUIRED)
    row = dict(obj, payload=Jsonb(obj))
    return tuple(row.get(c) for c in LEDGER_COLUMNS)


def row_for(topic: str, value: bytes):
    if topic == DLQ_TOPIC:
        return "dlq_events", dlq_row(value)
    if topic == LEDGER_TOPIC:
        return "ingest_ledger", ledger_row(value)
    raise Skip(f"unexpected topic {topic}")


# ------------------------------------------------------------------ database

class Store:
    def __init__(self, conn):
        self.conn = conn

    @classmethod
    def connect(cls):
        """libpq reads PGHOST, PGPORT, PGUSER, PGPASSWORD and PGDATABASE."""
        return cls(_connect())

    def reconnect(self):
        try:
            self.conn.close()
        except Exception:
            pass
        self.conn = _connect()

    def insert_many(self, table, rows):
        with self.conn.cursor() as cur:
            cur.executemany(SQL[table], rows)

    def insert_one(self, table, row):
        with self.conn.cursor() as cur:
            cur.execute(SQL[table], row)

    def write(self, batch: dict) -> list:
        """Insert every row in one transaction. If Postgres rejects a row, retry row by
        row and return the rejected ones as (table, row, error); the rest are written."""
        try:
            with self.conn.transaction():
                for table, rows in batch.items():
                    if rows:
                        self.insert_many(table, rows)
            return []
        except (psycopg.DataError, psycopg.IntegrityError):
            pass
        rejected = []
        for table, rows in batch.items():
            for row in rows:
                try:
                    with self.conn.transaction():
                        self.insert_one(table, row)
                except (psycopg.DataError, psycopg.IntegrityError) as e:
                    rejected.append((table, row, e))
        return rejected


def _connect():
    return psycopg.connect(autocommit=True, connect_timeout=5,
                           application_name="pulse-ingest-sink")


# ---------------------------------------------------------------------- loop

def _empty():
    return {"dlq_events": [], "ingest_ledger": []}


def _flush(consumer, store, batch, stop, sleep):
    wait = 0.5
    while True:
        try:
            rejected = store.write(batch)
            break
        except psycopg.OperationalError as e:
            log(f"database unavailable ({e}); retrying in {wait:g}s, nothing committed")
            sleep(wait)
            wait = min(wait * 2, RETRY_MAX_S)
            if stop.is_set():
                return False
            try:
                store.reconnect()
            except psycopg.OperationalError:
                pass
    for table, row, err in rejected:
        STATS["rejected"] += 1
        log(f"ERROR {table} row rejected by Postgres, skipped: {err}; key {row[0]!r}")
    for table, rows in batch.items():
        STATS[table] += len(rows) - sum(1 for t, _, _ in rejected if t == table)
    consumer.commit(asynchronous=False)
    return True


def run(consumer, store, stop, flush_n=FLUSH_N, flush_s=FLUSH_S, sleep=time.sleep):
    batch, pending, first = _empty(), 0, None
    while not stop.is_set():
        msg = consumer.poll(0.2)
        if msg is not None and msg.error() is None:
            try:
                table, row = row_for(msg.topic(), msg.value())
                batch[table].append(row)
            except Skip as e:
                STATS["skipped"] += 1
                log(f"ERROR {msg.topic()} message skipped: {e}")
            pending += 1                # skipped ones too, so the commit moves past them
            first = first or time.monotonic()
        elif msg is not None:
            log(f"consumer error: {msg.error()}")
        rows = sum(len(r) for r in batch.values())
        if pending and (rows >= flush_n or time.monotonic() - first >= flush_s):
            if not _flush(consumer, store, batch, stop, sleep):
                return
            batch, pending, first = _empty(), 0, None
    if pending:
        _flush(consumer, store, batch, stop, sleep)


def from_the_beginning(consumer, partitions):
    """on_assign: read every partition from its first offset (rule 3)."""
    from confluent_kafka import OFFSET_BEGINNING
    for p in partitions:
        p.offset = OFFSET_BEGINNING
    consumer.assign(partitions)


# ---------------------------------------------------------------------- main

def _store_when_up():
    for attempt in range(60):
        try:
            return Store.connect()
        except psycopg.OperationalError as e:
            if attempt == 0:
                log(f"database not ready ({e}); retrying every 2s")
            time.sleep(2)
    raise SystemExit("could not reach the database")


def _consumer():
    from confluent_kafka import Consumer
    c = Consumer({"bootstrap.servers": BOOTSTRAP,
                  "group.id": GROUP_ID,
                  "auto.offset.reset": "earliest",
                  "enable.auto.commit": False})
    c.subscribe([DLQ_TOPIC, LEDGER_TOPIC], on_assign=from_the_beginning)
    return c


def _on_signal(signum, frame_):
    _STOP.set()


def main():
    signal.signal(signal.SIGTERM, _on_signal)
    signal.signal(signal.SIGINT, _on_signal)
    from prometheus_client import start_http_server
    start_http_server(METRICS_PORT)
    log(f"group={GROUP_ID} {DLQ_TOPIC} -> dlq_events | {LEDGER_TOPIC} -> ingest_ledger "
        f"({BOOTSTRAP}); /metrics on :{METRICS_PORT}")
    store = _store_when_up()
    c = _consumer()
    try:
        run(c, store, _STOP)
    finally:
        c.close()
        log(f"stopped {STATS}")


if __name__ == "__main__":
    main()
