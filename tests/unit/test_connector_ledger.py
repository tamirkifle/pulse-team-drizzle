"""
The connector's ingest-ledger timeline (ING-03, docs/contracts/ingest-ledger.md),
on the real read loop against a local TCP listener: no emulator, no Kafka.

stream_connected on a connection's first line, with down_s and the previous
reason on a reconnect; stream_disconnected only for a connection that delivered
a line; a gap record after every reconnect; eviction, SIGTERM and the T1.7 test
disconnect.
"""
import json, pathlib, socket, sys, threading, time
import pytest
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import load, ROOT

conn = load(ROOT / "src" / "ingestion" / "connector.py", "connector_under_test")


def line(dev, seq, second):
    return (b'{"device_id": "pulse-dev-%03d", "ts": "2026-11-01T17:%02d:%02d.000Z", "seq": %d, '
            b'"heart_rate_bpm": 70.0}\n' % (dev, second // 60, second % 60, seq))


class FakeProducer:
    def __init__(self):
        self.sent = []

    def produce(self, topic, key=None, value=None, headers=None):
        self.sent.append((topic, value, headers))

    def poll(self, timeout=0):
        pass

    def flush(self, timeout=0):
        pass

    def ledger(self):
        return [json.loads(v) for t, v, _ in self.sent if t == conn.LEDGER]

    def events(self):
        return [r["event"] for r in self.ledger()]


class StopAfter(threading.Event):
    """_STOP that records each pause of the read loop and ends the run after n."""
    def __init__(self, n):
        super().__init__()
        self.n, self.waits = n, []

    def wait(self, timeout=None):
        self.waits.append(timeout)
        if len(self.waits) >= self.n:
            self.set()
        return self.is_set()


class Source:
    """A local listener that plays one script per connection, in order: send the
    bytes, hold the socket open hold_s, then close."""
    def __init__(self, scripts):
        self.srv = socket.socket()
        self.srv.bind(("127.0.0.1", 0))
        self.srv.listen(4)
        self.port = self.srv.getsockname()[1]
        threading.Thread(target=self._serve, args=(scripts,), daemon=True).start()

    def _serve(self, scripts):
        for payload, hold_s in scripts:
            c, _ = self.srv.accept()
            c.sendall(payload)
            time.sleep(hold_s)
            c.close()
        self.srv.close()


@pytest.fixture(autouse=True)
def fresh(monkeypatch):
    conn.STATS.update(produced=0, dropped=0, delivery_errors=0)
    conn._full.update(until=0.0)
    monkeypatch.setattr(conn, "TRACKER", conn.RunTracker(mint=iter(f"r-{i}" for i in range(1, 99)).__next__))
    monkeypatch.setattr(conn, "WATCH", conn.Watchdog())
    monkeypatch.setattr(conn, "GAP_WINDOW_S", 0.3)
    monkeypatch.setattr(conn, "source_status",
                        lambda timeout=2.0: {"running": True, "connected_clients": 1, "events_emitted": 10})
    monkeypatch.setattr(conn, "control_record", lambda limit=1000, timeout=2.0: [])
    conn._TEST_DISCONNECT.clear()


def drive(monkeypatch, port, stop):
    monkeypatch.setattr(conn, "EMU_HOST", "127.0.0.1")
    monkeypatch.setattr(conn, "DATA_PORT", port)
    monkeypatch.setattr(conn, "_STOP", stop)
    p = FakeProducer()
    conn.run(p)
    return p


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def test_refused_connects_write_nothing_and_back_off(monkeypatch):
    stop = StopAfter(5)
    p = drive(monkeypatch, free_port(), stop)
    assert "stream_disconnected" not in p.events()     # #3 review: not one every 2 s
    assert stop.waits == [0.5, 1.0, 2.0, 4.0, 5.0]


def test_stream_connected_comes_with_the_first_line(monkeypatch):
    src = Source([(line(1, 1, 1) + line(1, 2, 2), 0.2)])
    p = drive(monkeypatch, src.port, StopAfter(1))
    led = p.ledger()
    assert [r["event"] for r in led] == ["connector_started", "stream_connected", "stream_disconnected"]
    assert "down_s" not in led[1]                       # not a reconnect
    d = led[2]
    assert d["reason"] == "source_closed" and d["detail"] == "socket closed by server"
    assert "disconnected_at" in d


def test_a_connection_that_never_delivers_a_line_is_not_a_connection(monkeypatch):
    src = Source([(b"", 0.1)])
    p = drive(monkeypatch, src.port, StopAfter(1))
    assert p.events() == ["connector_started"]


def test_a_reconnect_carries_down_s_and_reason_and_writes_the_gap(monkeypatch):
    first = line(1, 1, 1) + line(1, 2, 2) + line(2, 1, 1) + line(2, 2, 2)
    second = line(1, 7, 7) + line(2, 6, 6)
    src = Source([(first, 0.1), (second, 0.6)])
    p = drive(monkeypatch, src.port, StopAfter(2))
    led = p.ledger()
    assert [r["event"] for r in led] == ["connector_started", "stream_connected", "stream_disconnected",
                                         "stream_connected", "gap", "stream_disconnected"]
    again = led[3]
    assert again["reason"] == "source_closed" and again["down_s"] >= 0
    gap = led[4]
    assert gap["missing"] == {"pulse-dev-001": [3, 6], "pulse-dev-002": [3, 5]}
    assert gap["missing_events"] == 7 and gap["devices_with_gap"] == 2
    assert gap["run_id"] == "warmup"
    assert gap["reconnected_at"] and gap["disconnected_at"] and gap["evicted_at"] is None


def test_a_disconnect_inside_the_window_still_writes_the_gap(monkeypatch):
    monkeypatch.setattr(conn, "GAP_WINDOW_S", 30)
    src = Source([(line(1, 1, 1), 0.1), (line(1, 5, 5), 0.1)])
    p = drive(monkeypatch, src.port, StopAfter(2))
    gap = [r for r in p.ledger() if r["event"] == "gap"]
    assert gap and gap[0]["missing"] == {"pulse-dev-001": [2, 4]}


def test_sigterm_writes_the_tail_and_stream_disconnected(monkeypatch):
    stop = threading.Event()
    src = Source([(line(1, 1, 1) + b'{"device_id": "pulse-dev-001", "ts"', 3)])
    threading.Timer(0.5, stop.set).start()
    r0 = {r: conn.RECONNECTS.labels(reason=r)._value.get() for r in conn.REASONS}
    p = drive(monkeypatch, src.port, stop)
    led = p.ledger()
    assert led[-1]["event"] == "stream_disconnected" and led[-1]["reason"] == "connector_stopped"
    raw = [(v, dict(h)) for t, v, h in p.sent if t == conn.RAW_TOPIC]
    assert raw[-1][1]["flags"] == b"cut_at_disconnect"
    assert {r: conn.RECONNECTS.labels(reason=r)._value.get() for r in conn.REASONS} == r0


def test_an_eviction_reconnects_and_says_so(monkeypatch):
    src = Source([(line(1, 1, 1), 5), (line(1, 9, 9), 0.1)])
    calls = []

    def evicted(conn_id, quiet_s, needed):
        calls.append(conn_id)
        return (conn_id, 1234.5, 0, 1, 10) if len(calls) == 1 else None

    monkeypatch.setattr(conn.WATCH, "evicted", evicted)
    before = conn.RECONNECTS.labels(reason="evicted")._value.get()
    p = drive(monkeypatch, src.port, StopAfter(2))
    led = p.ledger()
    ev = [r for r in led if r["event"] == "eviction_detected"][0]
    assert ev["connected_clients"] == 0 and ev["clients_when_connected"] == 1
    d = [r for r in led if r["event"] == "stream_disconnected"][0]
    assert d["reason"] == "evicted" and d["evicted_at"] == conn.iso_ms(1234.5)
    assert conn.RECONNECTS.labels(reason="evicted")._value.get() - before == 1
    gap = [r for r in led if r["event"] == "gap"][0]
    assert gap["evicted_at"] == conn.iso_ms(1234.5)


def test_the_t17_test_disconnect_pauses_and_is_not_counted(monkeypatch):
    monkeypatch.setattr(conn, "TEST_DISCONNECT_S", 0.2)
    src = Source([(line(1, 1, 1), 3), (line(1, 3, 3), 0.1)])
    threading.Timer(0.4, conn._TEST_DISCONNECT.set).start()
    stop = StopAfter(2)
    r0 = {r: conn.RECONNECTS.labels(reason=r)._value.get() for r in conn.REASONS}
    p = drive(monkeypatch, src.port, stop)
    d = [r for r in p.ledger() if r["event"] == "stream_disconnected"][0]
    assert d["reason"] == "test_disconnect"
    assert stop.waits[0] == 0.2
    r1 = {r: conn.RECONNECTS.labels(reason=r)._value.get() for r in conn.REASONS}
    assert r1["source_closed"] - r0["source_closed"] == 1   # only the second, real close
    assert {k: r1[k] - r0[k] for k in r0 if k != "source_closed"} == {k: 0 for k in r0 if k != "source_closed"}


# --- the run across a reconnect --------------------------------------------

def test_an_emulator_restart_moves_every_device_to_a_new_run(monkeypatch):
    p = FakeProducer()
    conn.TRACKER.assign("pulse-dev-001", 30, b"2026-11-01T17:00:30.000Z")
    monkeypatch.setattr(conn, "source_status", lambda timeout=2.0: {"events_emitted": 5})
    outage = {"emitted": 9000}
    conn.check_run_change(p, outage)
    assert outage["restarted"] is True
    assert p.ledger()[0]["event"] == "run_started" and p.ledger()[0]["cause"] == "reconnect_check"
    # seq 40 > 30: no reset line, but the device is on the new run anyway
    assert conn.TRACKER.assign("pulse-dev-001", 40, b"2026-11-01T17:01:40.000Z")[0] == "r-1"


def test_a_profile_change_while_away_keeps_old_stragglers_in_the_old_run(monkeypatch):
    p = FakeProducer()
    conn.TRACKER = conn.RunTracker("r-0", first_ts="2026-11-01T17:00:00.000Z",
                                   mint=iter(["r-1"]).__next__)
    conn.TRACKER.assign("pulse-dev-001", 30, b"2026-11-01T17:00:30.000Z")
    monkeypatch.setattr(conn, "source_status", lambda timeout=2.0: {"events_emitted": 9500})
    monkeypatch.setattr(conn, "control_record", lambda limit=1000, timeout=2.0: [
        {"kind": "control", "scenario": "profile", "ts": "2026-11-01T17:00:40.000Z"}])
    conn.check_run_change(p, {"emitted": 9000})
    assert p.ledger()[0]["first_ts"] == "2026-11-01T17:00:40.000Z"
    assert conn.TRACKER.assign("pulse-dev-001", 35, b"2026-11-01T17:00:35.000Z")[0] == "r-0"
    assert conn.TRACKER.assign("pulse-dev-001", 40, b"2026-11-01T17:01:20.000Z")[0] == "r-1"


def test_no_change_while_away_changes_nothing(monkeypatch):
    p = FakeProducer()
    conn.check_run_change(p, {"emitted": 9})
    assert p.ledger() == [] and conn.TRACKER.newest == "warmup"


# --- after a connector restart ---------------------------------------------

def test_the_raw_events_tail_seeds_the_first_gap(monkeypatch):
    conn.TRACKER = conn.RunTracker("r-5")
    tail = ({("pulse-dev-001", "r-5"): (40, b"2026-11-01T17:00:40.000Z"),
             ("pulse-dev-002", "r-4"): (99, b"2026-11-01T16:00:00.000Z")}, 1000.0)
    resume = conn.resume_from_tail(tail, [])
    assert resume["before"] == {"pulse-dev-001": ("r-5", 40)}
    assert resume["disconnected_at"] == 1000.0 and resume["reason"] == "connector_restarted"
    assert conn.TRACKER.snapshot() == {"pulse-dev-001": ("r-5", 40)}


def test_a_clean_stop_starts_the_outage_at_its_stream_disconnected():
    conn.TRACKER = conn.RunTracker("r-5")
    tail = ({("pulse-dev-001", "r-5"): (40, b"2026-11-01T17:00:40.000Z")}, 1000.0)
    ledger = [{"event": "stream_connected", "source_id": conn.SOURCE_ID},
              {"event": "stream_disconnected", "source_id": conn.SOURCE_ID,
               "disconnected_at": conn.iso_ms(1000.5)},
              {"event": "connector_stopped", "source_id": conn.SOURCE_ID}]
    assert conn.resume_from_tail(tail, ledger)["disconnected_at"] == pytest.approx(1000.5)


def test_no_tail_means_no_gap():
    assert conn.resume_from_tail(({}, None), []) is None


def test_after_a_restart_check_the_tail_is_not_seeded():
    conn.TRACKER = conn.RunTracker("r-5")
    tail = ({("pulse-dev-001", "r-5"): (40, b"2026-11-01T17:00:40.000Z")}, 1000.0)
    resume = conn.resume_from_tail(tail, [], seed=False)
    assert resume["before"] == {"pulse-dev-001": ("r-5", 40)}
    assert conn.TRACKER.snapshot() == {}


class TailMsg:
    def __init__(self, partition, offset, value, headers):
        self._p, self._o, self._v, self._h = partition, offset, value, headers

    def partition(self): return self._p
    def offset(self): return self._o
    def value(self): return self._v
    def headers(self): return self._h
    def error(self): return None


class TailConsumer:
    """Two partitions: p0 has data, p1 is empty."""
    def __init__(self, msgs, recent=True):
        self.msgs, self.recent, self.assigned = list(msgs), recent, None

    def list_topics(self, topic, timeout=None):
        class T: partitions = {0: None, 1: None}
        class M: topics = {topic: T}
        return M

    def offsets_for_times(self, tps, timeout=None):
        for tp in tps:
            tp.offset = 0 if self.recent else -1
        return tps

    def get_watermark_offsets(self, tp, timeout=None):
        return (0, len(self.msgs)) if tp.partition == 0 else (0, 0)

    def assign(self, tps):
        self.assigned = [(tp.partition, tp.offset) for tp in tps]

    def poll(self, timeout=None):
        return self.msgs.pop(0) if self.msgs else None

    def close(self):
        pass


def hdrs(run="r-5", origin=b"live", at="2026-11-01T17:00:41.000Z", source=None):
    return [("source_id", (source or conn.SOURCE_ID).encode()), ("run_id", run.encode()),
            ("origin", origin), ("ingested_at", at.encode())]


def test_read_raw_tail_keeps_live_lines_of_this_source_and_the_highest_seq():
    pytest.importorskip("confluent_kafka")
    msgs = [TailMsg(0, 0, line(1, 39, 39), hdrs()),
            TailMsg(0, 1, line(1, 40, 40), hdrs(at="2026-11-01T17:00:42.000Z")),
            TailMsg(0, 2, line(1, 99, 59), hdrs(origin=b"dlq_replay", at="2026-11-01T18:00:00.000Z")),
            TailMsg(0, 3, line(2, 7, 7), hdrs(source="emu-2"))]
    best, newest = conn.read_raw_tail(timeout_s=2, consumer=TailConsumer(msgs))
    assert best == {("pulse-dev-001", "r-5"): (40, b"2026-11-01T17:00:40.000Z")}
    assert newest == conn.epoch_of("2026-11-01T17:00:42.000Z")


def test_read_raw_tail_falls_back_to_the_last_records_when_nothing_is_recent():
    pytest.importorskip("confluent_kafka")
    c = TailConsumer([TailMsg(0, 0, line(1, 1, 1), hdrs())], recent=False)
    conn.read_raw_tail(timeout_s=2, consumer=c)
    assert c.assigned == [(0, 0)]               # max(low, high - TAIL_MAX) with high = 1


# --- found in code review ---------------------------------------------------

def test_a_restart_run_keeps_the_launch_entry_as_first_ts(monkeypatch):
    # without it profile_changed_since(entries, None) is always False: a later
    # profile change in this run would never be found
    p = FakeProducer()
    monkeypatch.setattr(conn, "source_status", lambda timeout=2.0: {"events_emitted": 5})
    monkeypatch.setattr(conn, "control_record", lambda limit=1000, timeout=2.0: [
        {"kind": "control", "scenario": "profile", "ts": "2026-11-01T17:05:00.000Z"}])
    conn.check_run_change(p, {"emitted": 9000})
    assert p.ledger()[0]["first_ts"] == "2026-11-01T17:05:00.000Z"
    assert conn.TRACKER.snapshot() == {}
    assert conn.profile_changed_since(
        [{"kind": "control", "scenario": "profile", "ts": "2026-11-01T17:09:00.000Z"}],
        conn.TRACKER.newest_first_ts)


def test_the_run_is_switched_once_per_outage(monkeypatch):
    # a connection that drops before its first line comes back to the same outage
    p = FakeProducer()
    monkeypatch.setattr(conn, "source_status", lambda timeout=2.0: {"events_emitted": 5})
    outage = {"emitted": 9000}
    conn.check_run_change(p, outage)
    conn.check_run_change(p, outage)
    assert [r["event"] for r in p.ledger()] == ["run_started"]
