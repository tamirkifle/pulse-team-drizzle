"""
The produce path: the value is never mutated, and a drop is never silent.

FakeProducer keeps this a unit test. confluent-kafka is not installed for the
test run, and BufferError is a builtin, so the queue-full path needs no broker.
"""
import json, pathlib, sys
import pytest
from jsonschema import Draft7Validator
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import load, ROOT, sample, schema

conn = load(ROOT / "src" / "ingestion" / "connector.py", "connector_under_test")


class FakeProducer:
    def __init__(self, raises=0):
        self.raises = raises            # how many produce() calls raise BufferError
        self.sent = []
        self.produce_calls = 0
        self.polls = []

    def produce(self, topic, key=None, value=None, headers=None):
        self.produce_calls += 1
        if self.raises:
            self.raises -= 1
            raise BufferError("queue full")
        self.sent.append({"topic": topic, "key": key, "value": value, "headers": headers})

    def poll(self, timeout=0):
        self.polls.append(timeout)


@pytest.fixture(autouse=True)
def reset_stats():
    # the module object is shared with the other connector unit files
    conn.STATS.update(produced=0, dropped=0, delivery_errors=0)
    conn._last_drop.update(at=0.0, total=0)


def test_the_value_reaches_kafka_byte_for_byte():
    raw = sample("normal.json").encode()
    p = FakeProducer()
    assert conn.send(p, "raw-events", b"pulse-dev-003", raw) is True
    assert p.sent[0]["value"] == raw
    # and is therefore still a valid event, which is what the smoke test checks
    assert not list(Draft7Validator(schema()).iter_errors(json.loads(p.sent[0]["value"])))


def test_a_full_queue_is_drained_once_and_then_succeeds():
    p = FakeProducer(raises=1)
    assert conn.send(p, "raw-events", b"k", b"v") is True
    assert p.produce_calls == 2
    assert p.polls[0] == 0.2
    assert conn.STATS["dropped"] == 0


def test_a_still_full_queue_drops_and_counts_instead_of_raising():
    p = FakeProducer(raises=99)
    assert conn.send(p, "raw-events", b"k", b"v") is False
    assert conn.STATS["dropped"] == 1


def test_the_drop_path_does_not_re_enter_send():
    # the regression test for routing the drop report through send(), which
    # raises BufferError at exactly the moment a drop happens
    p = FakeProducer(raises=99)
    conn.send(p, "raw-events", b"k", b"v")
    before = p.produce_calls
    conn.report_drops(p, now=conn.DROP_EVERY + 1)
    assert p.produce_calls - before == 1


def test_drop_reports_are_rate_limited():
    p = FakeProducer(raises=99)
    conn.send(p, "raw-events", b"k", b"v")
    assert conn.report_drops(p, now=100.0) is True
    conn.send(p, "raw-events", b"k", b"v")
    assert conn.report_drops(p, now=100.0 + conn.DROP_EVERY - 0.1) is False
    assert conn.report_drops(p, now=100.0 + conn.DROP_EVERY + 0.1) is True


def test_an_unchanged_drop_count_is_not_reported_again():
    p = FakeProducer(raises=99)
    conn.send(p, "raw-events", b"k", b"v")
    assert conn.report_drops(p, now=100.0) is True
    assert conn.report_drops(p, now=1000.0) is False


def test_the_drop_report_carries_the_running_total():
    p = FakeProducer(raises=99)
    for _ in range(3):
        conn.send(p, "raw-events", b"k", b"v")
    p.raises = 0                        # let the ledger write through
    conn.report_drops(p, now=100.0)
    rec = json.loads(p.sent[-1]["value"])
    assert rec["event"] == "producer_drops"
    assert rec["drops_total"] == 3
    assert rec["source_id"] == conn.SOURCE_ID


def test_a_ledger_record_carries_the_contract_fields():
    p = FakeProducer()
    conn.ledger(p, "stream_connected", connection_id="c-0001")
    rec = json.loads(p.sent[0]["value"])
    assert rec["event"] == "stream_connected"
    assert rec["source_id"] == conn.SOURCE_ID
    assert rec["run_id"] == conn.TRACKER.newest
    assert rec["connection_id"] == "c-0001"
    assert "logged_at" in rec and "ts" not in rec
    assert p.sent[0]["key"] == conn.SOURCE_ID.encode()


def test_delivery_errors_are_counted():
    conn._delivery_report(None, object())
    assert conn.STATS["delivery_errors"] == 0
    conn._delivery_report("broker down", object())
    assert conn.STATS["delivery_errors"] == 1
