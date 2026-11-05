"""
ING-05: every dlq-events and ingest-ledger message has a row, also after F1
(50 corrupt `mixed` plus a 15 s schema change), and a bad record does not stop
the sink.

Needs the full stack (`make up`). Takes about 40 s. Skipped when the stack is down.
"""
import base64, json, os, pathlib, sys, time, urllib.request, uuid
import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import load, port_open, ROOT

CONTROL_PORT = int(os.getenv("EMULATOR_CONTROL_PORT", "9001"))
KAFKA = os.getenv("KAFKA_BOOTSTRAP", f"localhost:{os.getenv('KAFKA_PORT', '29092')}")
PG = dict(host="localhost", port=int(os.getenv("POSTGRES_PORT", "5432")), dbname="pulse",
          user="pulse", password=os.getenv("POSTGRES_PASSWORD", "pulse"))

pytestmark = [
    pytest.mark.smoke,
    pytest.mark.skipif(not (port_open("localhost", CONTROL_PORT) and port_open("localhost", PG["port"])),
                       reason="stack is not running - `make up` first"),
]


def control(path, body=None):
    data = json.dumps(body).encode() if body is not None else b""
    req = urllib.request.Request(f"http://localhost:{CONTROL_PORT}{path}", data=data,
                                 headers={"Content-Type": "application/json"}, method="POST")
    return json.loads(urllib.request.urlopen(req, timeout=5).read() or b"{}")


def ends(topic):
    """{partition: high watermark} for a topic."""
    from confluent_kafka import Consumer, TopicPartition
    c = Consumer({"bootstrap.servers": KAFKA, "group.id": f"smoke-{uuid.uuid4()}"})
    try:
        parts = c.list_topics(topic, timeout=10).topics[topic].partitions
        return {p: c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1] for p in parts}
    finally:
        c.close()


def read(topic, start=None):
    """Every message value from start ({partition: offset}, default: the beginning) to now."""
    from confluent_kafka import Consumer, TopicPartition, OFFSET_BEGINNING
    stop = ends(topic)
    c = Consumer({"bootstrap.servers": KAFKA, "group.id": f"smoke-{uuid.uuid4()}",
                  "enable.auto.commit": False})
    c.assign([TopicPartition(topic, p, (start or {}).get(p, OFFSET_BEGINNING)) for p in stop])
    out, done, deadline = [], {p for p, end in stop.items() if (start or {}).get(p, 0) >= end}, time.time() + 30
    while len(done) < len(stop) and time.time() < deadline:
        m = c.poll(1.0)
        if m is None or m.error():
            continue
        if m.offset() < stop[m.partition()]:
            out.append(m.value())
        if m.offset() >= stop[m.partition()] - 1:
            done.add(m.partition())
    c.close()
    assert len(done) == len(stop), f"could not read {topic} to its end"
    return out


def query(sql, params=()):
    import psycopg
    with psycopg.connect(**PG) as conn:
        return conn.execute(sql, params).fetchall()


def wait_for_rows(sql, keys, timeout_s=60):
    """Poll until every key is in the result of sql (one column, or a row tuple)."""
    keys, deadline = set(keys), time.time() + timeout_s
    while True:
        missing = keys - {r[0] if len(r) == 1 else tuple(r) for r in query(sql)}
        if not missing or time.time() > deadline:
            return missing
        time.sleep(2)


def test_every_message_has_a_row_after_f1():
    control("/reset")
    start = ends("dlq-events")
    control("/inject", {"scenario": "corrupt", "params": {"count": 50, "mode": "mixed"}})
    control("/inject", {"scenario": "schema-change"})
    time.sleep(20)                       # the 15 s rename, then the stream is clean again
    control("/reset")
    time.sleep(3)

    dlq_ids = {json.loads(v)["dlq_id"] for v in read("dlq-events", start)}
    assert len(dlq_ids) >= 50, f"F1 gave only {len(dlq_ids)} DLQ records"
    missing = wait_for_rows("SELECT dlq_id FROM dlq_events", dlq_ids)
    assert not missing, f"{len(missing)} of {len(dlq_ids)} DLQ records have no row, e.g. {sorted(missing)[:3]}"

    ledger = [json.loads(v) for v in read("ingest-ledger")]
    keys = {(r["source_id"], r["run_id"], r["logged_at"], r["event"]) for r in ledger}
    assert keys, "ingest-ledger is empty - is the connector up?"
    # Two ledger events on one key would share a row (ON CONFLICT DO NOTHING).
    assert len(keys) == len(ledger), f"{len(ledger) - len(keys)} ledger events share a key"
    missing = wait_for_rows(
        "SELECT source_id, run_id, to_char(logged_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"'), event "
        "FROM ingest_ledger", keys)
    assert not missing, f"{len(missing)} of {len(keys)} ledger records have no row, e.g. {sorted(missing)[:3]}"
    print(f"\nF1: {len(dlq_ids)} DLQ records and {len(keys)} ledger records, each with a row")


def test_two_runs_gap_records_in_one_ms_each_keep_a_row():
    """One reconnect can write a `gap` record for each of two runs in the same
    millisecond (ING-03). The key has run_id, so ON CONFLICT keeps both. Runs the
    sink's own INSERT in a transaction that is rolled back: nothing stays behind."""
    import psycopg
    sink = load(ROOT / "src" / "ingestion" / "ingest_sink" / "ingest_sink.py", "ingest_sink_key_smoke")
    source = f"smoke-key-{uuid.uuid4()}"
    rec = {"source_id": source, "event": "gap", "logged_at": "2026-11-02T10:00:00.000Z"}
    with psycopg.connect(**PG) as conn:
        for run in ("r-old", "r-new"):
            conn.execute(sink.SQL["ingest_ledger"],
                         sink.ledger_row(json.dumps(dict(rec, run_id=run)).encode()))
        n = conn.execute("SELECT count(*) FROM ingest_ledger WHERE source_id = %s", (source,)).fetchone()[0]
        conn.rollback()
    assert n == 2, f"{n} of 2 gap records kept a row"


def test_a_bad_record_does_not_stop_the_sink():
    """Records the validator could produce but Postgres would refuse as they are. They go
    to dlq-events only (never ingest-ledger: the connector reads that topic). source_id
    `smoke-test` keeps them out of any real run; they stay for the topic's 7 days."""
    from confluent_kafka import Producer
    tag = uuid.uuid4().hex[:8]
    base = {"source_id": "smoke-test", "run_id": f"smoke-{tag}", "connection_id": f"smoke-{tag}",
            "reason_code": "malformed_json", "rule": "json",
            "detail": [{"reason_code": "malformed_json", "rule": "json", "message": "x"}],
            "device_id": "pulse-dev-001", "seq": 5, "origin": "live", "replay_of": None,
            "flags": None, "ingested_at": "2026-11-02T00:00:00.000Z",
            "validated_at": "2026-11-02T00:00:00.001Z", "contract_version": "smoke"}

    def rec(line_no, raw: bytes, **over):
        return dict(base, dlq_id=f"smoke-test:smoke-{tag}:{line_no}", line_no=line_no,
                    raw_line=raw.decode("utf-8", "replace"),
                    raw_line_b64=base64.b64encode(raw).decode(), **over)

    nul, boolean, huge, clean = (rec(1, b'{"seq": 5\x00}'), rec(2, b'{"seq": true}', seq=True),
                                 rec(3, b'{"seq": 1099511627776}', seq=2**40), rec(4, b'{"x'))
    bad_time = rec(5, b'{"y', validated_at="not a time")    # Postgres refuses this row
    surrogate = rec(6, b'{"device_id": "\\ud800"}', device_id="\ud800")   # cannot be UTF-8
    wrong_type = rec(7, b'{"z', flags={"a": 1})              # psycopg cannot send a dict
    p = Producer({"bootstrap.servers": KAFKA})
    p.produce("dlq-events", key=b"pulse-dev-001", value=b"not json at all")
    for r in (nul, boolean, huge, bad_time, surrogate, wrong_type, clean):
        p.produce("dlq-events", key=b"pulse-dev-001", value=json.dumps(r).encode())
    assert p.flush(10) == 0

    ids = [r["dlq_id"] for r in (nul, boolean, huge, surrogate, clean)]
    missing = wait_for_rows(f"SELECT dlq_id FROM dlq_events WHERE run_id = 'smoke-{tag}'", ids)
    assert not missing, f"no row for {sorted(missing)}: the sink stopped or skipped them"
    rows = dict(query("SELECT dlq_id, seq FROM dlq_events WHERE run_id = %s", (f"smoke-{tag}",)))
    assert rows[nul["dlq_id"]] == 5 and rows[clean["dlq_id"]] == 5
    assert rows[boolean["dlq_id"]] is None and rows[huge["dlq_id"]] is None
    assert bad_time["dlq_id"] not in rows                   # skipped; the clean one after it landed
    assert wrong_type["dlq_id"] not in rows                 # skipped before the database
    assert query("SELECT device_id FROM dlq_events WHERE dlq_id = %s",
                 (surrogate["dlq_id"],)) == [("�",)]
    raw, b64 = query("SELECT raw_line, raw_line_b64 FROM dlq_events WHERE dlq_id = %s", (nul["dlq_id"],))[0]
    assert "�" in raw and base64.b64decode(b64) == b'{"seq": 5\x00}'
