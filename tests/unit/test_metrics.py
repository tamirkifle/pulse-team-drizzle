"""
/metrics on the connector and the validator (ING-07, docs/contracts/metrics.md).

Counters keep counting across the tests in a file (the module is shared), so
every check is a delta. The disconnect paths run the real read loop against a
local TCP listener: no emulator, no Kafka.
"""
import json, pathlib, socket, sys, threading, time
import pytest
from jsonschema import Draft7Validator
from prometheus_client import generate_latest
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import load, ROOT, sample, schema

conn = load(ROOT / "src" / "ingestion" / "connector.py", "connector_under_test")
val = load(ROOT / "src" / "ingestion" / "validator" / "validator.py", "validator_under_test")
pm = load(ROOT / "src" / "ingestion" / "pulse_metrics.py", "pulse_metrics_under_test")


def value(mod, name, **labels):
    return mod.REG.get_sample_value(name, labels) or 0.0


class FakeProducer:
    def __init__(self, raises=0):
        self.raises, self.sent = raises, []

    def produce(self, topic, key=None, value=None, headers=None):
        if self.raises:
            self.raises -= 1
            raise BufferError("queue full")
        self.sent.append({"topic": topic, "key": key, "value": value, "headers": headers})

    def poll(self, timeout=0):
        pass

    def flush(self, timeout=0):
        pass


@pytest.fixture(autouse=True)
def fresh_state(monkeypatch):
    conn.STATS.update(produced=0, dropped=0, delivery_errors=0)
    conn._last_drop.update(at=0.0, total=0)
    conn._full.update(until=0.0)
    monkeypatch.setattr(conn, "TRACKER", conn.RunTracker())


# --- the shared helper -------------------------------------------------------

def test_epoch_of_reads_the_contract_timestamp_as_utc():
    assert pm.epoch_of(b"1970-01-01T00:00:01.500Z") == 1.5
    assert pm.epoch_of("1970-01-01T00:00:01.500Z") == 1.5


@pytest.mark.parametrize("bad", [None, b"", b"not a time", "2026-10-13T00:57:06.363",
                                 "2026-13-40T00:00:00.000Z", 12345])
def test_epoch_of_is_none_for_anything_else(bad):
    assert pm.epoch_of(bad) is None


def test_a_negative_delay_is_clamped_to_zero():
    reg = pm.registry()
    h = pm.delay_histogram(reg, "ingest")
    assert pm.observe_delay(h, 0.0, "1970-01-01T00:00:05.000Z") is True
    assert reg.get_sample_value("pulse_stage_delay_seconds_sum", {"stage": "ingest"}) == 0.0
    assert reg.get_sample_value("pulse_stage_delay_seconds_count", {"stage": "ingest"}) == 1.0


def test_an_unreadable_ts_observes_nothing():
    reg = pm.registry()
    h = pm.delay_histogram(reg, "ingest")
    assert pm.observe_delay(h, 10.0, None) is False
    assert reg.get_sample_value("pulse_stage_delay_seconds_count", {"stage": "ingest"}) == 0.0


def test_loading_the_connector_twice_does_not_collide():
    # the default registry would raise "Duplicated timeseries" here
    again = load(ROOT / "src" / "ingestion" / "connector.py", "connector_loaded_again")
    assert again.REG is not conn.REG


def test_each_service_serves_only_its_own_metrics():
    c = generate_latest(conn.REG).decode()
    v = generate_latest(val.REG).decode()
    assert "pulse_connector_connected" in c and "pulse_validator_" not in c
    assert "pulse_validator_events_total" in v and "pulse_connector_" not in v
    assert 'stage="ingest"' in c and 'stage="validate"' not in c
    assert 'stage="validate"' in v and 'stage="ingest"' not in v


def test_every_label_value_exists_before_anything_happens():
    for r in conn.REASONS:
        assert conn.REG.get_sample_value("pulse_connector_reconnects_total", {"reason": r}) is not None
    for r in ("valid", "dlq"):
        assert val.REG.get_sample_value("pulse_validator_events_total", {"result": r}) is not None
    for c in val.CODE_ORDER:
        assert val.REG.get_sample_value("pulse_validator_dlq_total", {"reason_code": c}) is not None


# --- connector: the produce path ---------------------------------------------

def test_ingest_delay_is_ingested_at_minus_ts(monkeypatch):
    line = sample("normal.json").encode()
    ts = json.loads(line)["ts"]
    t0 = pm.epoch_of(ts)
    monkeypatch.setattr(conn.time, "time", lambda: t0 + 0.75)
    before_sum = value(conn, "pulse_stage_delay_seconds_sum", stage="ingest")
    before_le1 = value(conn, "pulse_stage_delay_seconds_bucket", stage="ingest", le="1.0")
    before_le05 = value(conn, "pulse_stage_delay_seconds_bucket", stage="ingest", le="0.5")
    p = FakeProducer()
    conn.handle_line(p, line, [], conn.base_headers("c-test-0001"), 1)
    assert value(conn, "pulse_stage_delay_seconds_sum", stage="ingest") - before_sum == pytest.approx(0.75)
    assert value(conn, "pulse_stage_delay_seconds_bucket", stage="ingest", le="1.0") - before_le1 == 1
    assert value(conn, "pulse_stage_delay_seconds_bucket", stage="ingest", le="0.5") - before_le05 == 0
    # the header carries the same clock read
    headers = dict(p.sent[-1]["headers"])
    assert pm.epoch_of(headers["ingested_at"]) == pytest.approx(t0 + 0.75, abs=0.001)


def test_a_line_without_a_ts_is_produced_but_not_timed():
    before = value(conn, "pulse_stage_delay_seconds_count", stage="ingest")
    p = FakeProducer()
    conn.handle_line(p, b"\x00\xffgarbage pulse-dev-004", [], conn.base_headers("c-test-0001"), 1)
    assert len(p.sent) == 1
    assert value(conn, "pulse_stage_delay_seconds_count", stage="ingest") == before


def test_a_drop_in_send_is_counted():
    before = value(conn, "pulse_connector_producer_drops_total")
    assert conn.send(FakeProducer(raises=99), "raw-events", b"k", b"v") is False
    assert value(conn, "pulse_connector_producer_drops_total") - before == 1


def test_a_dropped_run_started_is_counted_too(monkeypatch):
    monkeypatch.setattr(conn, "BOUNDARY_WAIT", 0)
    before = value(conn, "pulse_connector_producer_drops_total")
    start = conn.TRACKER.force_new_run("restart_check", first_ts="2026-11-01T00:00:00.000Z")
    assert conn.write_run_started(FakeProducer(raises=99), start) is False
    assert value(conn, "pulse_connector_producer_drops_total") - before == 1
    assert conn.STATS["dropped"] == 1           # the metric equals the ledger's drops_total


# --- connector: the read loop ------------------------------------------------

class OneShotStop(threading.Event):
    """_STOP whose first wait (the 2 s pause after a disconnect) ends the run."""
    def wait(self, timeout=None):
        self.set()
        return True


class Source:
    """A local TCP listener that plays one connection: send `payload`, then
    close it or keep it open."""
    def __init__(self, payload=b"", close=True, hold_s=0.0):
        self.srv = socket.socket()
        self.srv.bind(("127.0.0.1", 0))
        self.srv.listen(1)
        self.port = self.srv.getsockname()[1]
        threading.Thread(target=self._serve, args=(payload, close, hold_s), daemon=True).start()

    def _serve(self, payload, close, hold_s):
        c, _ = self.srv.accept()
        c.sendall(payload)
        if not close:
            time.sleep(hold_s)
        c.close()
        self.srv.close()


def drive(monkeypatch, port, status=None, stop=None):
    """Run the real read loop once against 127.0.0.1:port."""
    monkeypatch.setattr(conn, "EMU_HOST", "127.0.0.1")
    monkeypatch.setattr(conn, "DATA_PORT", port)
    monkeypatch.setattr(conn, "source_status", lambda timeout=2.0: status or {})
    monkeypatch.setattr(conn, "_STOP", stop or OneShotStop())
    events = []
    monkeypatch.setattr(conn, "ledger", lambda p, event, **f: events.append(event))
    conn.run(FakeProducer())
    return events


def reconnects():
    return {r: value(conn, "pulse_connector_reconnects_total", reason=r) for r in conn.REASONS}


def delta(after, before):
    return {k: after[k] - before[k] for k in after if after[k] != before[k]}


def test_a_server_close_counts_source_closed_and_every_line(monkeypatch):
    line = sample("normal.json").encode()
    src = Source(line + b"\n" + line + b"\n" + line + b"\n" + b'{"device_id": "pulse-dev-0')
    r0, l0 = reconnects(), value(conn, "pulse_connector_lines_total")
    events = drive(monkeypatch, src.port)
    assert delta(reconnects(), r0) == {"source_closed": 1}
    assert value(conn, "pulse_connector_lines_total") - l0 == 4     # 3 lines + the cut tail
    assert value(conn, "pulse_connector_connected") == 0
    assert "stream_disconnected" in events


def test_a_stopped_source_counts_source_stopped(monkeypatch):
    src = Source(sample("normal.json").encode() + b"\n")
    r0 = reconnects()
    drive(monkeypatch, src.port, status={"running": False})
    assert delta(reconnects(), r0) == {"source_stopped": 1}


def test_silence_counts_silent(monkeypatch):
    monkeypatch.setattr(conn, "SILENCE_S", 0.2)
    src = Source(sample("normal.json").encode() + b"\n", close=False, hold_s=3)
    r0 = reconnects()
    drive(monkeypatch, src.port)
    assert delta(reconnects(), r0) == {"silent": 1}


def test_a_refused_connect_is_not_a_lost_connection(monkeypatch):
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()                                   # nothing listens there now
    r0 = reconnects()
    drive(monkeypatch, port)
    assert delta(reconnects(), r0) == {}
    assert value(conn, "pulse_connector_connected") == 0


def test_connected_is_1_while_connected_and_0_after_sigterm(monkeypatch):
    stop = threading.Event()
    seen = []

    def ledger(p, event, **f):
        if event == "stream_connected":
            seen.append(value(conn, "pulse_connector_connected"))
            stop.set()                          # SIGTERM: the loop ends without an exception

    src = Source(sample("normal.json").encode() + b"\n", close=False, hold_s=3)
    monkeypatch.setattr(conn, "EMU_HOST", "127.0.0.1")
    monkeypatch.setattr(conn, "DATA_PORT", src.port)
    monkeypatch.setattr(conn, "source_status", lambda timeout=2.0: {})
    monkeypatch.setattr(conn, "_STOP", stop)
    monkeypatch.setattr(conn, "ledger", ledger)
    r0 = reconnects()
    conn.run(FakeProducer())
    assert seen == [1.0]
    assert value(conn, "pulse_connector_connected") == 0
    assert delta(reconnects(), r0) == {}


@pytest.mark.parametrize("exc,reason", [
    (conn.Disconnect("x", "silent"), "silent"),
    (ConnectionResetError(), "source_closed"),
    (BrokenPipeError(), "source_closed"),
    (OSError("boom"), "error"),
])
def test_disconnect_reason(exc, reason):
    assert conn.disconnect_reason(exc, status=lambda: {"running": True}) == reason
    assert conn.disconnect_reason(exc, status=lambda: {}) == reason
    assert conn.disconnect_reason(exc, status=lambda: {"running": False}) == "source_stopped"


# --- validator ---------------------------------------------------------------

class FakeMsg:
    def __init__(self, value, headers, key=b"pulse-dev-003"):
        self._v, self._h, self._k = value, headers, key

    def value(self):
        return self._v

    def headers(self):
        return self._h

    def key(self):
        return self._k


SCHEMA_V = Draft7Validator(schema())


def headers(ingested_at="1970-01-01T00:00:10.000Z", origin="live"):
    h = [("source_id", b"emu-1"), ("run_id", b"warmup"), ("connection_id", b"c-test-0001"),
         ("line_no", b"1"), ("origin", origin.encode())]
    if ingested_at:
        h.append(("ingested_at", ingested_at.encode()))
    return h


def test_a_valid_line_counts_valid_and_times_the_validate_stage(monkeypatch):
    monkeypatch.setattr(val.time, "time", lambda: 10.25)
    v0 = value(val, "pulse_validator_events_total", result="valid")
    s0 = value(val, "pulse_stage_delay_seconds_sum", stage="validate")
    p = FakeProducer()
    val.handle(p, FakeMsg(sample("normal.json").encode(), headers()), SCHEMA_V, "abc")
    assert value(val, "pulse_validator_events_total", result="valid") - v0 == 1
    assert value(val, "pulse_stage_delay_seconds_sum", stage="validate") - s0 == pytest.approx(0.25)
    # validated_at is the same clock read
    assert json.loads(p.sent[-1]["value"])["validated_at"] == "1970-01-01T00:00:10.250Z"


def test_a_dlq_line_counts_dlq_and_its_reason_code():
    d0 = value(val, "pulse_validator_events_total", result="dlq")
    r0 = value(val, "pulse_validator_dlq_total", reason_code="malformed_json")
    p = FakeProducer()
    val.handle(p, FakeMsg(b'{"device_id": "pulse-dev-0', headers()), SCHEMA_V, "abc")
    assert json.loads(p.sent[-1]["value"])["reason_code"] == "malformed_json"
    assert value(val, "pulse_validator_events_total", result="dlq") - d0 == 1
    assert value(val, "pulse_validator_dlq_total", reason_code="malformed_json") - r0 == 1


@pytest.mark.parametrize("h", [headers(origin="dlq_replay"), headers(ingested_at=None)])
def test_a_replayed_line_or_no_ingested_at_is_not_timed(h):
    c0 = value(val, "pulse_stage_delay_seconds_count", stage="validate")
    val.handle(FakeProducer(), FakeMsg(sample("normal.json").encode(), h), SCHEMA_V, "abc")
    assert value(val, "pulse_stage_delay_seconds_count", stage="validate") == c0


def test_the_status_check_after_a_disconnect_is_short(monkeypatch):
    seen = []
    monkeypatch.setattr(conn, "source_status", lambda timeout=2.0: seen.append(timeout) or {})
    assert conn.disconnect_reason(conn.Disconnect("x", "source_closed")) == "source_closed"
    assert seen == [0.5]


def test_a_produce_that_raises_counts_nothing():
    e0 = value(val, "pulse_validator_events_total", result="dlq")
    r0 = value(val, "pulse_validator_dlq_total", reason_code="malformed_json")
    with pytest.raises(BufferError):
        val.handle(FakeProducer(raises=1), FakeMsg(b"{", headers()), SCHEMA_V, "abc")
    assert value(val, "pulse_validator_events_total", result="dlq") == e0
    assert value(val, "pulse_validator_dlq_total", reason_code="malformed_json") == r0
