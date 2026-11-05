"""
A restarted connector keeps the run it was in (ING-09): it reads the last
run_started from ingest-ledger, and starts a new run if the control record
shows a profile change made while it was down.
"""
import json, pathlib, sys
import pytest
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import load, ROOT

conn = load(ROOT / "src" / "ingestion" / "connector.py", "connector_under_test")


@pytest.fixture(autouse=True)
def keep_tracker():
    # restore_run sets the module's TRACKER; the module is shared with other files
    saved = conn.TRACKER
    yield
    conn.TRACKER = saved


def started(run_id, first_ts, source="emu-1"):
    return {"event": "run_started", "source_id": source, "run_id": run_id,
            "previous_run_id": "warmup", "first_ts": first_ts}


def profile(ts):
    return {"ts": ts, "kind": "control", "scenario": "profile", "anomaly_id": "a-0001",
            "details": {"profile": "soak-200"}}


def test_last_run_started_picks_the_latest_for_this_source():
    records = [started("r-a", "2026-11-01T10:00:00.000Z"),
               {"event": "stream_connected", "source_id": "emu-1", "run_id": "r-a"},
               started("r-b", "2026-11-01T11:00:00.000Z"),
               started("r-other", "2026-11-01T12:00:00.000Z", source="emu-2"),
               {"event": "connector_stopped", "source_id": "emu-1", "run_id": "r-b"}]
    assert conn.last_run_started(records, "emu-1") == ("r-b", "2026-11-01T11:00:00.000Z")


def test_no_run_started_restores_warmup():
    assert conn.last_run_started([{"event": "connector_started", "source_id": "emu-1"}],
                                 "emu-1") == ("warmup", None)


def test_a_forced_run_restores_with_no_first_ts():
    rec = started("r-c", None)
    assert conn.last_run_started([rec], "emu-1") == ("r-c", None)


def test_profile_change_after_run_start_is_detected():
    assert conn.profile_changed_since([profile("2026-11-01T11:00:05.000Z")],
                                      "2026-11-01T11:00:00.000Z") is True


def test_older_profile_entry_is_not():
    entries = [profile("2026-11-01T10:59:59.000Z"),
               {"ts": "2026-11-01T11:30:00.000Z", "kind": "anomaly", "scenario": "late"}]
    assert conn.profile_changed_since(entries, "2026-11-01T11:00:00.000Z") is False


def test_warmup_never_triggers():
    # the emulator logs a profile entry at its own launch; that is not a run
    assert conn.profile_changed_since([profile("2026-11-01T11:00:05.000Z")], None) is False


def test_control_record_failure_is_none(monkeypatch):
    # None, not []: "the emulator did not answer" must differ from "no entries"
    monkeypatch.setattr(conn, "EMU_HOST", "127.0.0.1")
    monkeypatch.setattr(conn, "CTRL_PORT", 1)          # nothing listens on port 1
    assert conn.control_record(timeout=0.5) is None


def test_control_record_when_up_retries_until_it_answers():
    answers = iter([None, None, [profile("2026-11-01T11:00:05.000Z")]])
    waits = []
    got = conn.control_record_when_up(fetch=lambda: next(answers), wait=waits.append, every=2.0)
    assert got == [profile("2026-11-01T11:00:05.000Z")] and waits == [2.0, 2.0]


class FakeMsg:
    def __init__(self, offset, value):
        self._o, self._v = offset, value
    def offset(self): return self._o
    def value(self): return self._v
    def error(self): return None


class FakeConsumer:
    """A broker that holds offsets 0..2 but delivers only the ones given."""
    def __init__(self, deliver):
        self.deliver = list(deliver)
    def get_watermark_offsets(self, tp, timeout=None): return (0, 3)
    def assign(self, tps): pass
    def poll(self, timeout):
        return self.deliver.pop(0) if self.deliver else None
    def close(self): pass


def test_read_ledger_returns_every_record():
    recs = [json.dumps(started(f"r-{i}", None)).encode() for i in range(3)]
    c = FakeConsumer([FakeMsg(i, v) for i, v in enumerate(recs)])
    assert [r["run_id"] for r in conn.read_ledger(timeout_s=1, consumer=c)] == ["r-0", "r-1", "r-2"]


def test_read_ledger_that_stops_short_raises():
    # restoring from a partial ledger could pick warmup mid-run; fail instead,
    # and let the restart policy try again
    c = FakeConsumer([FakeMsg(0, json.dumps(started("r-0", None)).encode())])
    with pytest.raises(RuntimeError, match="ingest-ledger"):
        conn.read_ledger(timeout_s=0.3, consumer=c)


def test_restore_builds_the_tracker_and_returns_the_profile_ts():
    # restore writes nothing and switches nothing: connector_started goes to the
    # ledger first, still in the restored run (code review)
    ts = conn.restore_run([started("r-b", "2026-11-01T11:00:00.000Z")],
                          [profile("2026-11-01T11:05:00.000Z")])
    assert ts == "2026-11-01T11:05:00.000Z"
    assert conn.TRACKER.newest == "r-b"


def test_restore_without_a_profile_change_keeps_the_run():
    assert conn.restore_run([started("r-b", "2026-11-01T11:00:00.000Z")], []) is None
    assert conn.TRACKER.newest == "r-b"


def test_connector_started_is_written_before_the_restart_check(monkeypatch):
    sent = []
    monkeypatch.setattr(conn, "source_status", lambda: {})
    monkeypatch.setattr(conn, "ledger", lambda p, event, **f: sent.append((event, conn.TRACKER.newest)))
    monkeypatch.setattr(conn, "write_run_started", lambda p, st: sent.append(("run_started", st)))
    ts = conn.restore_run([started("r-b", "2026-11-01T11:00:00.000Z")],
                          [profile("2026-11-01T11:05:00.000Z")])
    conn.announce(None, ts)
    (ev1, run1), (ev2, start) = sent
    assert (ev1, run1) == ("connector_started", "r-b")
    assert ev2 == "run_started" and start.cause == "restart_check"
    # first_ts is the profile entry's ts, so a later restart can check against it
    assert (start.previous_run_id, start.first_ts, start.first_device) == ("r-b", "2026-11-01T11:05:00.000Z", None)
    assert conn.TRACKER.newest == start.run_id != "r-b"
    assert conn.TRACKER.newest_first_ts == "2026-11-01T11:05:00.000Z"
