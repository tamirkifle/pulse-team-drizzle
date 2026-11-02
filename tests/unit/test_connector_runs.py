"""
The connector tags every raw line with its own run and writes run_started
(contracts/raw-events.md#runs, contracts/ingest-ledger.md). ING-09.
"""
import json, pathlib, sys
import pytest
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import load, ROOT

conn = load(ROOT / "src" / "ingestion" / "connector.py", "connector_under_test")
runs = sys.modules["runs"]


class FakeProducer:
    def __init__(self):
        self.sent = []

    def produce(self, topic, key=None, value=None, headers=None):
        self.sent.append({"topic": topic, "key": key, "value": value, "headers": headers})

    def poll(self, timeout=0):
        pass


@pytest.fixture(autouse=True)
def fresh_tracker():
    n = iter(range(1, 1000))
    conn.TRACKER = runs.RunTracker(mint=lambda: f"r-{next(n)}")
    yield
    conn.TRACKER = runs.RunTracker()


def line(dev, seq, second):
    return (b'{"device_id": "%s", "ts": "2026-11-01T17:00:%02d.000Z", "seq": %d, '
            b'"heart_rate_bpm": 70.0}' % (dev.encode(), second, seq))


def feed(p, lines):
    base = conn.base_headers("c-0001")
    for i, ln in enumerate(lines, 1):
        conn.handle_line(p, ln, [], base, i)


def raw_runs(p):
    return [dict(m["headers"])["run_id"] for m in p.sent if m["topic"] == conn.RAW_TOPIC]


def test_lines_carry_their_run_in_headers():
    p = FakeProducer()
    feed(p, [line("pulse-dev-001", 11, 10), line("pulse-dev-001", 12, 11),
             line("pulse-dev-001", 1, 13),            # reset: new run
             line("pulse-dev-001", 10, 9)])           # old-run straggler
    assert raw_runs(p) == [b"warmup", b"warmup", b"r-1", b"warmup"]


def test_run_started_is_written_before_the_first_new_run_line():
    p = FakeProducer()
    feed(p, [line("pulse-dev-001", 12, 11), line("pulse-dev-001", 1, 13)])
    topics = [m["topic"] for m in p.sent]
    assert topics == [conn.RAW_TOPIC, conn.LEDGER, conn.RAW_TOPIC]
    rec = json.loads(p.sent[1]["value"])
    assert {k: rec[k] for k in ("event", "run_id", "previous_run_id", "first_device",
                                "first_ts", "cause")} == {
        "event": "run_started", "run_id": "r-1", "previous_run_id": "warmup",
        "first_device": "pulse-dev-001", "first_ts": "2026-11-01T17:00:13.000Z",
        "cause": "seq_reset"}
    assert rec["source_id"] == conn.SOURCE_ID and "logged_at" in rec


def test_the_raw_value_and_key_are_unchanged():
    p = FakeProducer()
    ln = line("pulse-dev-007", 5, 10)
    feed(p, [ln])
    assert p.sent[0]["value"] == ln and p.sent[0]["key"] == b"pulse-dev-007"


def test_ledger_records_use_the_newest_run():
    p = FakeProducer()
    feed(p, [line("pulse-dev-001", 12, 11), line("pulse-dev-001", 1, 13)])
    conn.ledger(p, "stream_connected", connection_id="c-0001")
    assert json.loads(p.sent[-1]["value"])["run_id"] == "r-1"


def test_a_line_with_no_device_gets_the_newest_run_and_key_unknown():
    p = FakeProducer()
    feed(p, [line("pulse-dev-001", 12, 11), line("pulse-dev-001", 1, 13), b"NOT-JSON{{{"])
    assert raw_runs(p)[-1] == b"r-1"
    assert p.sent[-1]["key"] == b"unknown"


# --- run_started is the one record that must not be dropped (code review) ----

class FullThenOk:
    """A producer whose queue is full for the first `full` produce calls."""
    def __init__(self, full):
        self.full, self.sent, self.polls = full, [], []
    def produce(self, topic, key=None, value=None, headers=None):
        if self.full:
            self.full -= 1
            raise BufferError("queue full")
        self.sent.append((topic, json.loads(value)))
    def poll(self, t):
        self.polls.append(t)


def _start():
    return runs.RunStart(run_id="r-x", previous_run_id="warmup", first_ts="2026-11-01T17:00:05.000Z",
                         first_device="pulse-dev-001", cause="seq_reset")


def test_run_started_is_retried_when_the_queue_is_full():
    p = FullThenOk(full=4)                      # send() would drop after 2 tries
    assert conn.write_run_started(p, _start()) is True
    assert [r["event"] for _, r in p.sent] == ["run_started"]


def test_run_started_gives_up_after_about_a_second():
    p = FullThenOk(full=10**6)
    assert conn.write_run_started(p, _start()) is False
    assert sum(p.polls) <= 1.5 and p.sent == []
