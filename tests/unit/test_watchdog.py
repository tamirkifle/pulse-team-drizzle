"""
The /status watchdog (ING-03): one ledger record per state change, never one per
poll, and an eviction only when our client count fell, we went quiet, and the
source kept emitting.
"""
import pathlib, sys
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import load, ROOT

wd = load(ROOT / "src" / "ingestion" / "watchdog.py", "watchdog_under_test")


def st(clients=1, emitted=1000, running=True):
    return {"connected_clients": clients, "events_emitted": emitted, "running": running}


def events(w, polls, start=0.0):
    out = []
    for i, s in enumerate(polls):
        out += [e for e, _ in w.poll(s, start + i)]
    return out


def test_a_running_source_writes_nothing():
    assert events(wd.Watchdog(), [st(), st(), st()]) == []


def test_unreachable_only_after_three_failed_polls_and_once():
    w = wd.Watchdog()
    assert events(w, [st(), None, None]) == []
    assert events(w, [None, None, None]) == ["source_unreachable"]
    assert events(w, [st()]) == ["source_running"]


def test_stopped_then_running():
    w = wd.Watchdog()
    assert events(w, [st(), st(running=False), st(running=False), st()]) == \
        ["source_stopped", "source_running"]


def test_a_source_stopped_at_the_first_poll_is_reported():
    assert events(wd.Watchdog(), [st(running=False)]) == ["source_stopped"]


def evicted_after(polls, quiet_s=3.0):
    w = wd.Watchdog()
    w.connection_open("c-1")
    events(w, polls)
    return w.evicted("c-1", quiet_s, 2.0)


def test_an_eviction_needs_the_count_to_fall_quiet_and_the_source_emitting():
    d = evicted_after([st(clients=1, emitted=100), st(clients=0, emitted=200), st(clients=0, emitted=300)])
    assert d is not None and d[2] == 0 and d[3] == 1


def test_no_eviction_while_we_still_read():
    assert evicted_after([st(1, 100), st(0, 200), st(0, 300)], quiet_s=0.5) is None


def test_no_eviction_when_the_source_went_quiet_too():
    assert evicted_after([st(1, 100), st(0, 200), st(0, 200)]) is None


def test_no_eviction_when_another_client_comes_back():
    # the smoke tests' port probe and the console both move connected_clients
    assert evicted_after([st(2, 100), st(1, 200), st(2, 300), st(2, 400)]) is None


def test_clients_when_connected_is_read_after_the_first_line():
    w = wd.Watchdog()
    events(w, [st(clients=0)])                  # not connected yet: nothing to compare
    w.connection_open("c-1")
    events(w, [st(clients=1)])
    assert w.clients_when_connected == 1


def test_a_drop_belongs_to_its_connection():
    w = wd.Watchdog()
    w.connection_open("c-1")
    events(w, [st(1, 100), st(0, 200), st(0, 300)])
    assert w.evicted("c-2", 5.0, 2.0) is None   # a stale flag cannot hit the next connection
    w.connection_closed()
    events(w, [st(0, 400)])
    assert w.drop is None
