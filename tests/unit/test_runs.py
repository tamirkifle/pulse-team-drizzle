"""
Run assignment, per contracts/raw-events.md#runs (ING-09).

Inside one run, a device's seq and ts rise together; a late event has both
lower. Only a new run makes seq fall while ts rises. These tests pin that rule
and the edges around it.
"""
import collections, gzip, json, pathlib, re, sys
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import load, ROOT

runs = load(ROOT / "src" / "ingestion" / "runs.py", "runs_under_test")

TRACE = pathlib.Path(__file__).parent / "data" / "run-boundary-2026-11-01.jsonl.gz"


def minter():
    n = iter(range(1, 1000))
    return lambda: f"r-{next(n)}"


def tracker(**kw):
    return runs.RunTracker(mint=minter(), **kw)


def ts(second, ms=0):
    return b"2026-11-01T17:00:%02d.%03dZ" % (second, ms)


# --- scan ---------------------------------------------------------------

def test_scan_reads_device_seq_ts():
    line = (b'{"device_id": "pulse-dev-003", "ts": "2026-10-13T00:57:06.363Z", "seq": 3, '
            b'"heart_rate_bpm": 130.9, "spo2_pct": 96.6, "steps_cumulative": 14117, '
            b'"skin_temp_c": 35.9, "battery_pct": 60.3, "activity": "run"}')
    assert runs.scan(line) == ("pulse-dev-003", 3, b"2026-10-13T00:57:06.363Z")


def test_scan_truncated_line_keeps_only_the_device():
    assert runs.scan(b'{"device_id": "pulse-dev-006", "ts":') == ("pulse-dev-006", None, None)


def test_scan_rejects_a_ts_that_is_not_millisecond_width():
    line = b'{"device_id": "pulse-dev-006", "ts": "2026-10-13T00:57:06.36Z", "seq": 4}'
    assert runs.scan(line) == ("pulse-dev-006", 4, None)


def test_scan_cut_inside_seq_digits_is_unreadable():
    # a cut_at_disconnect tail: the real seq was 412, the line ends after "4"
    tail = b'{"device_id": "pulse-dev-003", "ts": "2026-11-01T17:00:11.000Z", "seq": 4'
    assert runs.scan(tail) == ("pulse-dev-003", None, b"2026-11-01T17:00:11.000Z")


def test_scan_non_integer_seq_is_unreadable():
    for bad in (b"1e9", b"12.5", b"-3"):
        line = b'{"device_id": "pulse-dev-003", "ts": "2026-11-01T17:00:11.000Z", "seq": ' + bad + b', "x": 1}'
        assert runs.scan(line)[1] is None, bad


def test_scan_seq_as_the_last_field():
    assert runs.scan(b'{"device_id": "pulse-dev-003", "seq": 412}')[1] == 412


def test_scan_garbage_line():
    assert runs.scan(b"NOT-JSON{{{[garbage line from device pulse-dev-002") == ("pulse-dev-002", None, None)


# --- run ids ------------------------------------------------------------

def test_run_id_format():
    a, b = runs.new_run_id(), runs.new_run_id()
    assert re.fullmatch(r"r-\d{8}-\d{4}-[0-9a-f]{6}", a)
    assert a != b


# --- the rule -----------------------------------------------------------

def test_before_any_reset_everything_is_warmup():
    t = tracker()
    assert t.assign("pulse-dev-001", 10, ts(1)) == ("warmup", None)
    assert t.assign("pulse-dev-001", 11, ts(2)) == ("warmup", None)
    assert t.newest == "warmup"


def test_reset_mints_once_for_all_devices():
    t = tracker()
    devs = ["pulse-dev-001", "pulse-dev-002", "pulse-dev-003"]
    for i, d in enumerate(devs):
        t.assign(d, 10 + i, ts(1))
    first = t.assign(devs[0], 1, ts(5))
    assert first == ("r-1", runs.RunStart(run_id="r-1", previous_run_id="warmup",
                                           first_ts="2026-11-01T17:00:05.000Z",
                                           first_device="pulse-dev-001", cause="seq_reset"))
    assert t.assign(devs[1], 1, ts(5, 10)) == ("r-1", None)
    assert t.assign(devs[2], 1, ts(5, 20)) == ("r-1", None)
    assert t.newest == "r-1"
    assert t.newest_first_ts == "2026-11-01T17:00:05.000Z"


def test_old_run_straggler_after_reset_keeps_old_run():
    t = tracker()
    t.assign("pulse-dev-001", 12, ts(4))
    t.assign("pulse-dev-001", 1, ts(5))
    assert t.assign("pulse-dev-001", 11, ts(3)) == ("warmup", None)
    assert t.assign("pulse-dev-001", 2, ts(6)) == ("r-1", None)


def test_new_run_late_below_reset_seq_stays_in_new_run():
    t = tracker()
    t.assign("pulse-dev-001", 12, ts(4))
    assert t.assign("pulse-dev-001", 2, ts(6))[0] == "r-1"      # seq 1 was held back
    t.assign("pulse-dev-001", 3, ts(7))
    assert t.assign("pulse-dev-001", 1, ts(5)) == ("r-1", None)


def test_late_event_inside_run_is_not_a_reset():
    t = tracker()
    t.assign("pulse-dev-001", 12, ts(12))
    assert t.assign("pulse-dev-001", 9, ts(9)) == ("warmup", None)
    assert t.assign("pulse-dev-001", 13, ts(13)) == ("warmup", None)
    assert t.newest == "warmup"


def test_second_profile_while_device_lags_joins_newest():
    t = tracker()
    t.assign("pulse-dev-001", 30, ts(10))
    t.assign("pulse-dev-002", 30, ts(10))
    assert t.assign("pulse-dev-001", 1, ts(20))[0] == "r-1"
    t.assign("pulse-dev-001", 9, ts(28))
    assert t.assign("pulse-dev-001", 1, ts(30))[0] == "r-2"
    assert t.assign("pulse-dev-002", 1, ts(31)) == ("r-2", None)


def test_second_profile_during_the_first_pass_is_a_reset():
    # the second POST /profile lands while every device has sent only seq 1
    t = tracker()
    t.assign("pulse-dev-001", 50, ts(5))
    assert t.assign("pulse-dev-001", 1, ts(10))[0] == "r-1"
    assert t.assign("pulse-dev-001", 1, ts(12))[0] == "r-2"
    assert t.assign("pulse-dev-001", 2, ts(14)) == ("r-2", None)


def test_device_first_seen_mid_run_gets_newest_without_mint():
    t = tracker()
    t.assign("pulse-dev-001", 30, ts(10))
    t.assign("pulse-dev-001", 1, ts(20))
    assert t.assign("pulse-dev-150", 1, ts(21)) == ("r-1", None)
    assert t.assign("pulse-dev-150", 2, ts(22)) == ("r-1", None)


def test_unreadable_seq_or_ts_uses_device_run():
    t = tracker()
    t.assign("pulse-dev-001", 30, ts(10))
    t.assign("pulse-dev-002", 30, ts(10))
    t.assign("pulse-dev-001", 1, ts(20))            # dev-001 -> r-1, dev-002 still warmup
    assert t.assign("pulse-dev-002", None, None) == ("warmup", None)
    assert t.assign("pulse-dev-001", 2, None) == ("r-1", None)
    assert t.assign("pulse-dev-002", None, ts(21)) == ("warmup", None)


def test_unreadable_lines_never_reset():
    t = tracker()
    t.assign("pulse-dev-001", 30, ts(10))
    assert t.assign("pulse-dev-001", 1, None) == ("warmup", None)
    assert t.newest == "warmup"


def test_no_device_uses_newest():
    t = tracker()
    t.assign("pulse-dev-001", 30, ts(10))
    t.assign("pulse-dev-001", 1, ts(20))
    assert t.assign(None, None, None) == ("r-1", None)


def test_force_new_run():
    t = tracker(run_id="r-old", first_ts="2026-11-01T16:00:00.000Z")
    t.assign("pulse-dev-001", 30, ts(10))
    start = t.force_new_run("restart_check")
    assert start == runs.RunStart(run_id="r-1", previous_run_id="r-old", first_ts=None,
                                  first_device=None, cause="restart_check")
    assert t.newest == "r-1"
    assert t.assign("pulse-dev-002", 5, ts(11)) == ("r-1", None)


def test_force_new_run_keeps_a_given_first_ts():
    t = tracker()
    start = t.force_new_run("restart_check", first_ts="2026-11-01T17:05:00.000Z")
    assert start.first_ts == "2026-11-01T17:05:00.000Z"
    assert t.newest_first_ts == "2026-11-01T17:05:00.000Z"


def test_restored_run_is_the_newest():
    t = tracker(run_id="r-old", first_ts="2026-11-01T16:00:00.000Z")
    assert t.newest == "r-old" and t.newest_first_ts == "2026-11-01T16:00:00.000Z"
    assert t.assign("pulse-dev-001", 500, ts(10)) == ("r-old", None)


# --- the probe trace (emulator, soak-200, Nov 1) -------------------------

def test_probe_trace_has_no_false_gaps_or_duplicates():
    """Replay 70 s of the emulator: 200 corrupt, a late inject 1 s before a
    profile change, a second profile change, and a late inject right after it.
    Every (run, device) must hold each seq once, and every missing seq must be
    a line whose seq could not be read (a corrupt line)."""
    t = tracker()
    seqs = collections.defaultdict(list)
    unreadable = collections.Counter()
    starts = []
    with gzip.open(TRACE, "rt") as f:
        for row in map(json.loads, f):
            ts_b = row["ts"].encode() if row["ts"] else None
            run, start = t.assign(row["dev"], row["seq"], ts_b)
            if start:
                starts.append(start)
            if row["seq"] is None:
                unreadable[(run, row["dev"])] += 1
            else:
                seqs[(run, row["dev"])].append(row["seq"])

    assert [s.run_id for s in starts] == ["r-1", "r-2"]
    assert {run for run, _ in seqs} == {"warmup", "r-1", "r-2"}
    for (run, dev), got in seqs.items():
        assert len(got) == len(set(got)), (run, dev, "duplicate seq")
        low = min(got) if run == "warmup" else 1
        missing = (max(got) - low + 1) - len(got)
        assert missing == unreadable[(run, dev)], (run, dev, sorted(got))


# --- after a restart (code review, Nov 1) -------------------------------------

def test_old_run_straggler_after_a_plain_restore_does_not_mint():
    # connector restarted within the late window of a profile change: the
    # device's first line is new-run, then an old-run late event (higher seq,
    # older ts) arrives. It must not raise last_seq, or seq 51 looks like a reset.
    t = tracker(run_id="r-B", first_ts="2026-11-01T17:00:00.000Z")
    assert t.assign("pulse-dev-001", 50, ts(10)) == ("r-B", None)
    t.assign("pulse-dev-001", 600, ts(7))
    assert t.assign("pulse-dev-001", 51, ts(11)) == ("r-B", None)
    assert t.newest == "r-B"


def test_old_run_straggler_after_restart_check_does_not_mint_again():
    t = tracker(run_id="r-old", first_ts="2026-11-01T16:00:00.000Z")
    t.force_new_run("restart_check", first_ts="2026-11-01T17:00:00.000Z")
    assert t.assign("pulse-dev-001", 1, ts(1)) == ("r-1", None)
    t.assign("pulse-dev-001", 600, b"2026-11-01T16:59:58.000Z")
    assert t.assign("pulse-dev-001", 2, ts(2)) == ("r-1", None)
    assert t.newest == "r-1"


def test_a_real_reset_after_a_straggler_is_still_found():
    t = tracker(run_id="r-B", first_ts="2026-11-01T17:00:00.000Z")
    t.assign("pulse-dev-001", 50, ts(10))
    t.assign("pulse-dev-001", 600, ts(7))
    assert t.assign("pulse-dev-001", 1, ts(20))[0] == "r-1"


# --- after a reconnect that found a new run (#94) --------------------------

def ts_m(minute, second=0):
    return b"2026-11-01T17:%02d:%02d.000Z" % (minute, second)


def soak_then_switch(t, heard, absent):
    """A run with every device, then a reconnect into a run that has only the
    heard devices (the profile changed while we were away)."""
    for d in heard + absent:
        t.assign(d, 300, ts_m(1))
    return t.switch_all("reconnect_check", ts_m(2).decode())


def test_device_absent_from_a_reconnect_run_joins_the_next_run_on_seq_1():
    # Garima's M1 stack, Nov 16: soak-200, a reconnect into a 50-device run,
    # normal-10 runs, then soak-200. Devices 051-200 stayed on the reconnect run.
    t = tracker(run_id="r-soak")
    heard = ["pulse-dev-%03d" % i for i in range(1, 51)]
    absent = ["pulse-dev-%03d" % i for i in range(51, 201)]
    assert soak_then_switch(t, heard, absent).run_id == "r-1"
    for d in heard:
        assert t.assign(d, 400, ts_m(3)) == ("r-1", None)
    for minute, run in ((10, "r-2"), (20, "r-3")):            # two normal-10 runs
        assert t.assign(heard[0], 1, ts_m(minute))[0] == run
        for d in heard[1:10]:
            assert t.assign(d, 1, ts_m(minute, 1)) == (run, None)
    assert t.assign(heard[0], 1, ts_m(30))[0] == "r-4"         # soak-200
    for d in heard[1:] + absent:
        assert t.assign(d, 1, ts_m(30, 1)) == ("r-4", None)
    for d in heard + absent:
        assert t.assign(d, 2, ts_m(30, 5)) == ("r-4", None)
    assert t.newest == "r-4"


def test_device_absent_from_a_reconnect_run_does_not_mint():
    t = tracker(run_id="r-soak")
    soak_then_switch(t, ["pulse-dev-001"], ["pulse-dev-051"])
    t.assign("pulse-dev-001", 400, ts_m(3))
    t.assign("pulse-dev-001", 1, ts_m(10))                    # r-2
    assert t.assign("pulse-dev-051", 1, ts_m(10, 1)) == ("r-2", None)
    assert t.newest == "r-2"


def test_device_heard_in_a_reconnect_run_stays_in_it():
    t = tracker(run_id="r-soak")
    soak_then_switch(t, ["pulse-dev-001", "pulse-dev-002"], [])
    assert t.assign("pulse-dev-001", 450, ts_m(3)) == ("r-1", None)   # seq passed the old one
    assert t.assign("pulse-dev-002", 120, ts_m(3)) == ("r-1", None)
    assert t.assign("pulse-dev-002", 121, ts_m(3, 1)) == ("r-1", None)
    assert t.newest == "r-1"


def test_device_heard_in_a_reconnect_run_still_resets_after_it():
    t = tracker(run_id="r-soak")
    soak_then_switch(t, ["pulse-dev-001"], [])
    t.assign("pulse-dev-001", 450, ts_m(3))
    assert t.assign("pulse-dev-001", 1, ts_m(10))[0] == "r-2"


def test_old_run_straggler_after_a_reconnect_run_keeps_the_old_run():
    t = tracker(run_id="r-soak")
    soak_then_switch(t, ["pulse-dev-001"], ["pulse-dev-051"])
    assert t.assign("pulse-dev-051", 301, ts_m(1, 30)) == ("r-soak", None)
    t.assign("pulse-dev-001", 400, ts_m(3))
    t.assign("pulse-dev-001", 1, ts_m(10))                    # r-2
    assert t.assign("pulse-dev-051", 1, ts_m(10, 1)) == ("r-2", None)


def test_late_reconnect_run_line_after_a_later_run_started_keeps_the_reconnect_run():
    # the device was in the reconnect run, but its first line there was held
    # back (late) until after another device started the next run
    t = tracker(run_id="r-soak")
    soak_then_switch(t, ["pulse-dev-001", "pulse-dev-002"], [])
    t.assign("pulse-dev-001", 400, ts_m(3))
    t.assign("pulse-dev-001", 1, ts_m(10))                    # r-2
    assert t.assign("pulse-dev-002", 7, ts_m(9, 58)) == ("r-1", None)
    assert t.assign("pulse-dev-002", 1, ts_m(10, 1)) == ("r-2", None)


def test_dropout_device_of_a_reconnect_run_joins_the_next_run():
    # dev-002 is in the reconnect run but silent (a dropout) the whole time
    t = tracker(run_id="r-soak")
    soak_then_switch(t, ["pulse-dev-001", "pulse-dev-002"], [])
    t.assign("pulse-dev-001", 450, ts_m(3))
    assert t.assign("pulse-dev-001", 1, ts_m(10))[0] == "r-2"
    assert t.assign("pulse-dev-002", 1, ts_m(10, 1)) == ("r-2", None)
    assert t.assign("pulse-dev-002", 2, ts_m(10, 2)) == ("r-2", None)


def test_two_reconnect_runs_keep_the_unheard_device_s_real_previous_run():
    t = tracker(run_id="r-soak")
    soak_then_switch(t, ["pulse-dev-001"], ["pulse-dev-051"])          # r-1
    t.switch_all("reconnect_check", ts_m(2, 3).decode())               # r-2
    assert t.assign("pulse-dev-051", 301, ts_m(1, 59)) == ("r-soak", None)


def test_limit_absent_device_heard_while_the_reconnect_run_is_newest_stays_in_it():
    # contract Limits: its first line of a later run comes before any device
    # of the reconnect run resets, so it is placed in the reconnect run
    t = tracker(run_id="r-soak")
    soak_then_switch(t, ["pulse-dev-001"], ["pulse-dev-051"])
    t.assign("pulse-dev-001", 450, ts_m(3))
    assert t.assign("pulse-dev-051", 1, ts_m(10)) == ("r-1", None)
    assert t.assign("pulse-dev-001", 1, ts_m(10, 1))[0] == "r-2"
    assert t.assign("pulse-dev-051", 2, ts_m(10, 2)) == ("r-1", None)
