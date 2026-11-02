"""
ING-05: the ingest sink copies dlq-events into dlq_events and ingest-ledger into
ingest_ledger. DLQ inputs come from the real validator mapping (the contract's
examples are abbreviated); the ledger input is the contract's own example.
"""
import json, pathlib, re, sys, threading
import psycopg
import pytest
from jsonschema import Draft7Validator
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import load, ROOT, schema

val = load(ROOT / "src" / "ingestion" / "validator" / "validator.py", "validator_for_sink")
sink = load(ROOT / "src" / "ingestion" / "ingest_sink" / "ingest_sink.py", "ingest_sink_under_test")

V = Draft7Validator(schema())
ENV = {"source_id": "emu-1", "run_id": "r-20261015-1800-3f9a21", "connection_id": "c-0001",
       "line_no": 812, "ingested_at": "2026-10-15T18:00:40.100Z", "origin": "live",
       "replay_of": None, "flags": None}


def dlq_message(line: bytes) -> bytes:
    obj, detail = val.failures(line, V)
    assert detail, "expected the validator to reject this line"
    return json.dumps(val.dlq_record(line, obj, detail, ENV, "4346cc5e5b88")).encode()


def as_dict(row):
    return dict(zip(sink.DLQ_COLUMNS, row))


def ledger_example() -> dict:
    text = (ROOT / "docs" / "contracts" / "ingest-ledger.md").read_text()
    block = re.search(r"## Example\s+```json\n(.*?)```", text, re.S).group(1)
    return json.loads(block)


# ------------------------------------------------------------------ dlq rows

def test_a_validator_dlq_record_becomes_a_row():
    msg = dlq_message(b'{"device_id": "pulse-dev-007", "seq": 41, "hr')
    rec = json.loads(msg)
    row = as_dict(sink.dlq_row(msg))
    assert row["dlq_id"] == "emu-1:c-0001:812"
    assert row["reason_code"] == "malformed_json" and row["rule"] == "json"
    assert row["device_id"] == "pulse-dev-007"            # from the byte scan
    assert row["seq"] is None
    assert row["raw_line_b64"] == rec["raw_line_b64"]
    assert row["detail"].obj == rec["detail"]               # sent as jsonb
    for k in ("source_id", "run_id", "connection_id", "line_no", "ingested_at", "origin",
              "replay_of", "flags", "validated_at", "contract_version"):
        assert row[k] == rec[k], k


def test_the_sink_never_sets_dlq_at_or_replayed_at():
    # dlq_at defaults to clock_timestamp() in the table; replay owns replayed_at.
    assert "dlq_at" not in sink.DLQ_COLUMNS and "replayed_at" not in sink.DLQ_COLUMNS


def test_a_nul_byte_in_raw_line_is_replaced_and_the_bytes_kept():
    # Postgres text and jsonb refuse NUL; raw_line_b64 keeps the exact bytes for replay.
    msg = dlq_message(b'{"device_id": "pulse-dev-001", "seq": 5\x00}')
    row = as_dict(sink.dlq_row(msg))
    assert "\x00" not in row["raw_line"] and "�" in row["raw_line"]
    assert row["raw_line_b64"] == json.loads(msg)["raw_line_b64"]
    assert "\x00" not in json.dumps(row["detail"].obj)


def test_a_nul_inside_detail_is_replaced():
    rec = json.loads(dlq_message(b'{"device_id": "pulse-dev-001", "seq": 5, "hr'))
    rec["detail"][0]["message"] = "bad \x00 value"
    row = as_dict(sink.dlq_row(json.dumps(rec).encode()))
    assert row["detail"].obj[0]["message"] == "bad � value"


def test_a_boolean_seq_is_stored_as_null():
    # Python counts True as an int, so the validator passes it through.
    msg = dlq_message(b'{"device_id": "pulse-dev-001", "seq": true}')
    assert json.loads(msg)["seq"] is True
    assert as_dict(sink.dlq_row(msg))["seq"] is None


@pytest.mark.parametrize("seq", [2**31, -2**31 - 1, 10**20])
def test_a_seq_outside_integer_is_stored_as_null(seq):
    rec = json.loads(dlq_message(b'{"device_id": "pulse-dev-001", "seq": 5, "hr'))
    rec["seq"] = seq
    assert as_dict(sink.dlq_row(json.dumps(rec).encode()))["seq"] is None


def test_a_seq_inside_integer_is_kept():
    rec = json.loads(dlq_message(b'{"device_id": "pulse-dev-001", "seq": 5, "hr'))
    rec["seq"] = 2**31 - 1
    assert as_dict(sink.dlq_row(json.dumps(rec).encode()))["seq"] == 2**31 - 1


@pytest.mark.parametrize("value", [b"not json", b"[1, 2]", b"\xff\xfe"])
def test_a_dlq_message_that_is_not_a_json_object_is_skipped(value):
    with pytest.raises(sink.Skip):
        sink.dlq_row(value)


@pytest.mark.parametrize("field", ["dlq_id", "raw_line_b64", "detail", "line_no"])
def test_a_dlq_message_without_a_required_field_is_skipped(field):
    rec = json.loads(dlq_message(b'{"device_id": "pulse-dev-001", "seq": 5, "hr'))
    rec[field] = None
    with pytest.raises(sink.Skip, match=field):
        sink.dlq_row(json.dumps(rec).encode())


@pytest.mark.parametrize("field,value", [("flags", {"a": 1}), ("connection_id", 7),
                                         ("validated_at", 1730505600), ("raw_line", ["x"]),
                                         ("device_id", 12)])
def test_a_dlq_field_of_the_wrong_type_is_skipped(field, value):
    # psycopg cannot send a dict, and a number for a timestamp fails on the server
    rec = json.loads(dlq_message(b'{"device_id": "pulse-dev-001", "seq": 5, "hr'))
    rec[field] = value
    with pytest.raises(sink.Skip, match=field):
        sink.dlq_row(json.dumps(rec).encode())


def test_a_lone_surrogate_is_replaced():
    # The validator keeps a parsed device_id as it is; json.loads gives back the lone
    # surrogate, which cannot be encoded as UTF-8.
    msg = dlq_message(b'{"device_id": "\\ud800", "seq": 3}')
    row = as_dict(sink.dlq_row(msg))
    for v in (row["device_id"], row["raw_line"], json.dumps(row["detail"].obj, ensure_ascii=False)):
        v.encode("utf-8")                                   # must not raise


# --------------------------------------------------------------- ledger rows

def test_the_contract_ledger_example_becomes_a_row():
    rec = ledger_example()
    row = dict(zip(sink.LEDGER_COLUMNS, sink.ledger_row(json.dumps(rec).encode())))
    assert (row["source_id"], row["run_id"], row["event"]) == (rec["source_id"], rec["run_id"], "gap")
    assert row["logged_at"] == rec["logged_at"]
    assert row["connection_id"] == rec["connection_id"]
    assert row["payload"].obj == rec                       # the whole event, as jsonb


def test_a_ledger_event_without_a_connection_keeps_it_null():
    rec = {"event": "connector_started", "source_id": "emu-1", "run_id": "warmup",
           "logged_at": "2026-11-01T17:00:00.000Z", "connection_id": None}
    row = dict(zip(sink.LEDGER_COLUMNS, sink.ledger_row(json.dumps(rec).encode())))
    assert row["connection_id"] is None


@pytest.mark.parametrize("field", ["source_id", "run_id", "event", "logged_at"])
def test_a_ledger_event_without_a_key_field_is_skipped(field):
    rec = ledger_example()
    del rec[field]
    with pytest.raises(sink.Skip, match=field):
        sink.ledger_row(json.dumps(rec).encode())


@pytest.mark.parametrize("field,value", [("event", {"a": 1}), ("logged_at", 1730505600),
                                         ("connection_id", ["c-1"])])
def test_a_ledger_field_of_the_wrong_type_is_skipped(field, value):
    rec = ledger_example()
    rec[field] = value
    with pytest.raises(sink.Skip, match=field):
        sink.ledger_row(json.dumps(rec).encode())


def test_row_for_routes_by_topic():
    assert sink.row_for(sink.DLQ_TOPIC, dlq_message(b'{"x'))[0] == "dlq_events"
    assert sink.row_for(sink.LEDGER_TOPIC, json.dumps(ledger_example()).encode())[0] == "ingest_ledger"


# ------------------------------------------------------- the write fallback

class FakeConn:
    def transaction(self):
        import contextlib
        return contextlib.nullcontext()


class Store(sink.Store):
    """sink.Store with the SQL replaced: a row whose key starts with 'bad' raises error."""
    def __init__(self, error=psycopg.DataError("value out of range")):
        super().__init__(FakeConn())
        self.written, self.error, self.calls = [], error, []

    def insert_many(self, table, rows):
        self.calls.append(("many", len(rows)))
        self._insert(table, rows)

    def insert_one(self, table, row):
        self.calls.append(("one", 1))
        self._insert(table, [row])

    def _insert(self, table, rows):
        if any(str(r[0]).startswith("bad") for r in rows):
            raise self.error
        self.written += [(table, r) for r in rows]


def test_a_row_the_database_rejects_is_skipped_and_the_rest_written():
    store = Store()
    rejected = store.write({"dlq_events": [("ok-1",), ("bad-2",), ("ok-3",)],
                            "ingest_ledger": [("emu-1",)]})
    assert [r for _, r in store.written] == [("ok-1",), ("ok-3",), ("emu-1",)]
    assert [(t, r) for t, r, _ in rejected] == [("dlq_events", ("bad-2",))]


def test_a_clean_batch_is_written_in_one_go():
    store = Store()
    assert store.write({"dlq_events": [("ok-1",), ("ok-2",)], "ingest_ledger": []}) == []
    assert store.calls == [("many", 2)]


@pytest.mark.parametrize("error", [ValueError("surrogates not allowed"),
                                   psycopg.IntegrityError("null value in column")])
def test_a_row_psycopg_cannot_send_is_also_isolated(error):
    store = Store(error)
    rejected = store.write({"dlq_events": [("bad-1",), ("ok-2",)], "ingest_ledger": []})
    assert [r for _, r in store.written] == [("ok-2",)] and len(rejected) == 1


def test_a_missing_table_is_not_treated_as_a_bad_row():
    # UndefinedTable is a ProgrammingError: skipping rows for it would drop every one.
    store = Store(psycopg.errors.UndefinedTable("relation \"dlq_events\" does not exist"))
    with pytest.raises(psycopg.ProgrammingError):
        store.write({"dlq_events": [("bad-1",)], "ingest_ledger": []})


# ------------------------------------------------------------- the loop

NOW = 1_800_000_000.0                   # a fixed "now" for the age check, in seconds


class Msg:
    def __init__(self, topic, value, age_s=1.0):
        self._t, self._v, self._ts = topic, value, int((NOW - age_s) * 1000)

    def topic(self): return self._t
    def value(self): return self._v
    def error(self): return None
    def timestamp(self): return (1, self._ts)          # TIMESTAMP_CREATE_TIME, ms


class FakeConsumer:
    def __init__(self, msgs, stop):
        self.msgs, self.stop, self.log = list(msgs), stop, []

    def poll(self, timeout):
        if self.msgs:
            return self.msgs.pop(0)
        self.stop.set()
        return None

    def commit(self, asynchronous=True):
        if getattr(self, "commit_fails", 0):
            self.commit_fails -= 1
            self.log.append("commit failed")
            from confluent_kafka import KafkaException
            raise KafkaException("Broker: Unknown member")
        self.log.append("commit")


class LoopStore:
    def __init__(self, log, fail_times=0, reject_first=0):
        self.log, self.fail_times, self.batches, self.reconnects = log, fail_times, [], 0
        self.reject_first = reject_first

    def write(self, batch):
        if self.fail_times:
            self.fail_times -= 1
            self.log.append("write failed")
            raise psycopg.OperationalError("server closed the connection")
        self.batches.append({t: list(r) for t, r in batch.items()})
        self.log.append("write")
        rows = [(t, r) for t, rs in batch.items() for r in rs][:self.reject_first]
        return [(t, r, psycopg.DataError("bad")) for t, r in rows]

    def reconnect(self):
        self.reconnects += 1


def run_loop(msgs, store_fail_times=0, flush_n=500, reject_first=0, commit_fails=0):
    stop = threading.Event()
    c = FakeConsumer(msgs, stop)
    c.commit_fails = commit_fails
    store = LoopStore(c.log, store_fail_times, reject_first)
    sink.run(c, store, stop, flush_n=flush_n, flush_s=60, sleep=lambda s: None, now=lambda: NOW)
    return c, store


def test_offsets_are_committed_only_after_the_rows_are_written():
    c, store = run_loop([Msg(sink.DLQ_TOPIC, dlq_message(b'{"x')),
                         Msg(sink.LEDGER_TOPIC, json.dumps(ledger_example()).encode())])
    assert c.log == ["write", "commit"]
    assert len(store.batches[0]["dlq_events"]) == 1 and len(store.batches[0]["ingest_ledger"]) == 1


def test_a_lost_database_is_retried_before_any_commit():
    # flush_n=1: the batch is written while the sink is running, not at shutdown
    c, store = run_loop([Msg(sink.DLQ_TOPIC, dlq_message(b'{"x'))], store_fail_times=2, flush_n=1)
    assert c.log == ["write failed", "write failed", "write", "commit"]
    assert store.reconnects == 2


def test_a_shutdown_during_a_database_outage_commits_nothing():
    # SIGTERM while the database is down: stop retrying; the batch is re-read on start.
    c, _ = run_loop([Msg(sink.DLQ_TOPIC, dlq_message(b'{"x'))], store_fail_times=99)
    assert "commit" not in c.log


def test_a_skipped_message_is_counted_and_committed_past():
    before = sink.STATS["skipped"]
    c, store = run_loop([Msg(sink.DLQ_TOPIC, b"not json"),
                         Msg(sink.DLQ_TOPIC, dlq_message(b'{"x'))])
    assert sink.STATS["skipped"] == before + 1
    assert c.log == ["write", "commit"] and len(store.batches[0]["dlq_events"]) == 1


def test_a_batch_of_only_skipped_messages_still_commits():
    c, _ = run_loop([Msg(sink.LEDGER_TOPIC, b"{}")])
    assert c.log[-1] == "commit"


def test_rows_the_database_rejects_are_counted_and_committed_past():
    before = dict(sink.STATS)
    c, _ = run_loop([Msg(sink.DLQ_TOPIC, dlq_message(b'{"x')) for _ in range(3)], reject_first=1)
    assert sink.STATS["rejected"] == before["rejected"] + 1
    assert sink.STATS["dlq_events"] == before["dlq_events"] + 2
    assert c.log == ["write", "commit"]


def test_a_failed_commit_is_logged_and_the_sink_goes_on():
    # e.g. after a long database outage the group has moved on; every start re-reads
    # from the beginning anyway, so the commit only feeds the lag panel.
    c, store = run_loop([Msg(sink.DLQ_TOPIC, dlq_message(b'{"x')) for _ in range(2)],
                        flush_n=1, commit_fails=1)
    assert c.log == ["write", "commit failed", "write", "commit"]
    assert len(store.batches) == 2


def test_a_dlq_message_older_than_the_table_keeps_is_skipped():
    # Kafka deletes whole segments, so dlq-events can hold a line for longer than the
    # 7 days the table keeps it. Re-inserting it would bring back a deleted row with an
    # empty replayed_at.
    old, new = Msg(sink.DLQ_TOPIC, dlq_message(b'{"old'), age_s=8 * 86400), Msg(sink.DLQ_TOPIC, dlq_message(b'{"x'))
    before = sink.STATS["expired"]
    c, store = run_loop([old, new])
    assert sink.STATS["expired"] == before + 1
    assert len(store.batches[0]["dlq_events"]) == 1 and c.log == ["write", "commit"]


def test_an_old_ledger_message_is_still_written():
    # ingest_ledger is a hypertable: its retention drops old chunks, so an old row comes
    # back only into a chunk that is dropped again.
    c, store = run_loop([Msg(sink.LEDGER_TOPIC, json.dumps(ledger_example()).encode(), age_s=8 * 86400)])
    assert len(store.batches[0]["ingest_ledger"]) == 1


def test_the_batch_flushes_at_flush_n():
    stop = threading.Event()
    msgs = [Msg(sink.DLQ_TOPIC, dlq_message(b'{"x')) for _ in range(5)]
    c = FakeConsumer(msgs, stop)
    store = LoopStore(c.log)
    sink.run(c, store, stop, flush_n=2, flush_s=60, sleep=lambda s: None, now=lambda: NOW)
    assert [len(b["dlq_events"]) for b in store.batches] == [2, 2, 1]


# --------------------------------------------------------- start position

def test_every_assigned_partition_starts_from_the_beginning():
    from confluent_kafka import OFFSET_BEGINNING, TopicPartition

    class C:
        def assign(self, parts): self.parts = parts

    c, parts = C(), [TopicPartition(sink.DLQ_TOPIC, 0, 1234), TopicPartition(sink.LEDGER_TOPIC, 0, 7)]
    sink.from_the_beginning(c, parts)
    assert [p.offset for p in c.parts] == [OFFSET_BEGINNING, OFFSET_BEGINNING]
