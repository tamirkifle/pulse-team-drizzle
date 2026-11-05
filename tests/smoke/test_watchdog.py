"""
ING-03: the watchdog and the ingest ledger, against the real emulator (#8's
"done when": T1.3, T1.4 and T1.7 in docs/test-plan.md).

Each test checks the gap record against what actually landed in raw-events:
with no failure injected, the seqs missing from raw-events across the outage
must be exactly the record's ranges. A range too short leaves seqs unexplained
in reconciliation; too long claims seqs we did receive.

Needs `make up`. Skipped when the stack is not up. T1.7 takes about 30 s, T1.4
about a minute. T1.3 waits for a real eviction (about 90 s on macOS, 180 s on
Linux), so it only runs with WATCHDOG_T13=1.
"""
import collections, json, os, pathlib, subprocess, sys, time, urllib.request
import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import load, port_open, ROOT

CONTROL_PORT = int(os.getenv("EMULATOR_CONTROL_PORT", "9001"))
KAFKA = os.getenv("KAFKA_BOOTSTRAP", f"localhost:{os.getenv('KAFKA_PORT', '29092')}")
PROFILE = os.getenv("WATCHDOG_PROFILE", "soak-200")

pytestmark = [
    pytest.mark.smoke,
    pytest.mark.skipif(not port_open("localhost", CONTROL_PORT),
                       reason="stack is not running - `make up` first"),
]

runs = load(ROOT / "src" / "ingestion" / "runs.py", "runs_watchdog_smoke")


def ctl(path, body=None):
    req = urllib.request.Request(f"http://localhost:{CONTROL_PORT}{path}",
                                 json.dumps(body).encode() if body is not None else None,
                                 {"Content-Type": "application/json"},
                                 method="POST" if body is not None else "GET")
    with urllib.request.urlopen(req, timeout=5) as r:
        return json.load(r)


def compose(*args, timeout=120):
    return subprocess.run(["docker", "compose", *args], capture_output=True, text=True,
                          timeout=timeout)


def consumer():
    ck = pytest.importorskip("confluent_kafka")
    return ck.Consumer({"bootstrap.servers": KAFKA, "group.id": f"watchdog-smoke-{time.time()}",
                        "enable.auto.commit": False})


def ends(c, topic):
    from confluent_kafka import TopicPartition
    parts = c.list_topics(topic, timeout=10).topics[topic].partitions
    return {p: c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1] for p in parts}


def read(c, topic, start):
    """Every record from the start offsets to the current end."""
    from confluent_kafka import TopicPartition
    end, out = ends(c, topic), []
    for p, lo in start.items():
        if end[p] <= lo:
            continue
        c.assign([TopicPartition(topic, p, lo)])
        while True:
            m = c.poll(5)
            assert m is not None, f"{topic}[{p}] stopped before offset {end[p]}"
            if m.error():
                continue
            out.append(m)
            if m.offset() >= end[p] - 1:
                break
    return out


def ledger_since(c, start, until=None, timeout=90):
    """Ledger records from `start`; waits until `until(records)` is true."""
    deadline = time.time() + timeout
    while True:
        recs = [json.loads(m.value()) for m in read(c, "ingest-ledger", start)]
        if until is None or until(recs) or time.time() > deadline:
            return recs
        time.sleep(2)


def has(event, **match):
    return lambda recs: any(r["event"] == event and all(r.get(k) == v for k, v in match.items())
                            for r in recs)


def seqs_by_device(msgs, run_id):
    seen = collections.defaultdict(set)
    for m in msgs:
        h = {k: v for k, v in (m.headers() or [])}
        if h.get("run_id") != run_id.encode() or h.get("origin") != b"live":
            continue
        device, seq, _ = runs.scan(m.value())
        if device and seq is not None:
            seen[device].add(seq)
    return seen


def assert_ranges_are_exactly_the_holes(gap, msgs):
    """No failure is injected, so every hole in raw-events across the outage is
    ours: the holes must be exactly the gap's ranges, and each range tight."""
    seen = seqs_by_device(msgs, gap["run_id"])
    holes = {}
    for device, s in seen.items():
        h = sorted(set(range(min(s), max(s) + 1)) - s)
        if h:
            holes[device] = h
    want = {d: list(range(a, b + 1)) for d, (a, b) in gap["missing"].items()}
    assert holes == want, f"{len(holes)} devices with holes vs {len(want)} in the gap record"


def reset_and_wait_connected(profile=None):
    """Clear injected failures; switch profile if asked (that starts a run, so
    wait past its gap window). Then wait for the connector."""
    ctl("/reset", {})
    if profile and ctl("/status").get("profile") != profile:
        ctl("/profile", {"preset": profile})
        time.sleep(12)
    for _ in range(60):
        if ctl("/status").get("connected_clients", 0) >= 1:
            return
        time.sleep(1)
    pytest.fail("the connector is not connected")


def test_t17_a_5_s_disconnect_is_a_5_s_interval_and_an_exact_gap():
    env = compose("exec", "-T", "connector", "env").stdout
    if "CONNECTOR_TEST_HOOKS=1" not in env:
        pytest.skip("the connector runs without CONNECTOR_TEST_HOOKS=1")
    reset_and_wait_connected(PROFILE)
    c = consumer()
    raw0, led0 = ends(c, "raw-events"), ends(c, "ingest-ledger")
    st = ctl("/status")
    rate = st["device_count"] * st["events_per_sec_per_device"]
    time.sleep(3)
    assert compose("kill", "-s", "SIGUSR2", "connector").returncode == 0
    recs = ledger_since(c, led0, has("gap"))
    d = next(r for r in recs if r["event"] == "stream_disconnected")
    assert d["reason"] == "test_disconnect"
    again = next(r for r in recs if r["event"] == "stream_connected")
    assert 4.5 <= again["down_s"] <= 8, again
    gap = next(r for r in recs if r["event"] == "gap")
    assert 4.5 <= gap["outage_s"] <= 8
    assert 0.6 * 5 * rate <= gap["missing_events"] <= 1.6 * 5 * rate, (gap["missing_events"], rate)
    time.sleep(3)                               # lines after the window, for the upper bounds
    assert_ranges_are_exactly_the_holes(gap, read(c, "raw-events", raw0))
    c.close()


def test_t14_an_emulator_restart_is_an_interval_a_new_run_and_a_gap():
    reset_and_wait_connected()
    c = consumer()
    raw0, led0 = ends(c, "raw-events"), ends(c, "ingest-ledger")
    assert compose("stop", "emulator").returncode == 0
    time.sleep(4)                               # past 3 failed polls: source_unreachable
    assert compose("start", "emulator").returncode == 0
    recs = ledger_since(c, led0, has("gap"), timeout=120)
    events = [r["event"] for r in recs]
    for e in ("stream_disconnected", "source_unreachable", "source_running",
              "run_started", "stream_connected", "gap"):
        assert e in events, f"{e} missing from {events}"
    started = next(r for r in recs if r["event"] == "run_started")
    assert started["cause"] in ("reconnect_check", "seq_reset")
    again = next(r for r in recs if r["event"] == "stream_connected")
    assert again["down_s"] >= 4
    gap = next(r for r in recs if r["event"] == "gap" and r["run_id"] == started["run_id"])
    devices = ctl("/status")["device_count"]
    assert gap["devices_seq_restarted"] == devices
    # every range of the new run starts at 1 and ends just before the device's first line
    time.sleep(3)
    seen = seqs_by_device(read(c, "raw-events", raw0), started["run_id"])
    assert len(seen) == devices                 # the new run is what flows downstream
    for device, (a, b) in gap["missing"].items():
        assert a == 1 and min(seen[device]) == b + 1
    c.close()


@pytest.mark.skipif(os.getenv("WATCHDOG_T13") != "1",
                    reason="slow (waits for a real eviction): set WATCHDOG_T13=1")
def test_t13_an_eviction_is_detected_and_its_gap_is_exact():
    reset_and_wait_connected(PROFILE)           # at 10 ev/s the 10,000-line queue takes 17 min
    c = consumer()
    raw0, led0 = ends(c, "raw-events"), ends(c, "ingest-ledger")
    assert compose("pause", "connector").returncode == 0
    try:
        deadline = time.time() + 300
        while ctl("/status")["connected_clients"] >= 1:
            assert time.time() < deadline, "not evicted within 300 s"
            time.sleep(1)
        time.sleep(2)
    finally:
        compose("unpause", "connector")
    recs = ledger_since(c, led0, has("gap"), timeout=120)
    assert any(r["event"] == "eviction_detected" for r in recs)
    d = next(r for r in recs if r["event"] == "stream_disconnected")
    assert d["reason"] == "evicted" and d.get("evicted_at")
    gap = next(r for r in recs if r["event"] == "gap")
    assert gap["missing_events"] > 0
    time.sleep(3)
    assert_ranges_are_exactly_the_holes(gap, read(c, "raw-events", raw0))
    c.close()
