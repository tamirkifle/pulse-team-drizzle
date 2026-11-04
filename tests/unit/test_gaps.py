"""
The ledger's `gap` record (ING-03, docs/contracts/ingest-ledger.md).

Reconciliation turns every seq in `missing` into O5, so the rule that matters
most is: never too short. A seq that falls outside every range stays unexplained
and fails M1.
"""
import pathlib, sys
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import load, ROOT

gaps = load(ROOT / "src" / "ingestion" / "gaps.py", "gaps_under_test")

OUTAGE = {"disconnected_at": "x", "evicted_at": None, "reconnected_at": "y", "outage_s": 5.0}


def ts(second, ms=0):
    return b"2026-11-01T17:%02d:%02d.%03dZ" % (second // 60, second % 60, ms)


def window(before, restarted=False):
    return gaps.GapWindow(before, OUTAGE, first_line_at=1000.0, restarted=restarted)


def feed(w, lines, start=1000.0, step=0.01):
    """lines: (device, run, seq, ts). Received step seconds apart from start."""
    for i, (d, r, s, t) in enumerate(lines):
        w.observe(d, r, s, t, start + i * step)


def test_a_plain_gap_is_last_plus_one_to_first_minus_one():
    w = window({"pulse-dev-001": ("r1", 100)})
    feed(w, [("pulse-dev-001", "r1", 106, ts(106))])
    feed(w, [("pulse-dev-001", "r1", 107, ts(107))], start=1001.0)
    out = w.finalize("r1")
    assert out["r1"]["missing"] == {"pulse-dev-001": [101, 105]}
    assert out["r1"]["missing_events"] == 5
    assert out["r1"]["devices_with_gap"] == 1


def test_a_late_line_from_the_outage_does_not_shorten_the_range():
    # seq 103 was made during the outage, held late, and released after we came
    # back: it must not become the first seq, or 104-105 would fall outside
    w = window({"pulse-dev-001": ("r1", 100)})
    feed(w, [("pulse-dev-001", "r1", 106, ts(106)),     # first line: fresh
             ("pulse-dev-001", "r1", 103, ts(103))])    # late, older ts
    assert w.finalize("r1")["r1"]["missing"] == {"pulse-dev-001": [101, 105]}


def test_a_late_line_first_on_the_connection_does_not_shorten_it_either():
    # the very first line we get is a late release; fresh lines follow
    w = window({"pulse-dev-001": ("r1", 100), "pulse-dev-002": ("r1", 100)})
    feed(w, [("pulse-dev-001", "r1", 102, ts(102)),     # late, released at once
             ("pulse-dev-002", "r1", 108, ts(108)),     # fresh
             ("pulse-dev-001", "r1", 108, ts(108))])
    out = w.finalize("r1")["r1"]["missing"]
    assert out["pulse-dev-001"] == [101, 107]
    assert out["pulse-dev-002"] == [101, 107]


def test_the_fresh_cut_is_taken_on_the_emulators_clock():
    w = window({"pulse-dev-001": ("r1", 100)})
    feed(w, [("pulse-dev-001", "r1", 105, ts(105, 200)),
             ("pulse-dev-001", "r1", 99, ts(99, 900))], start=1000.0)    # late, in the probe
    feed(w, [("pulse-dev-001", "r1", 104, ts(104))], start=1001.0)       # after the probe: late
    assert w.fresh_from == ts(105, 200)
    assert w.finalize("r1")["r1"]["missing"] == {"pulse-dev-001": [101, 104]}


def test_lines_received_together_are_all_fresh():
    # fresh lines of several devices within one probe: the cut is the oldest of them
    w = window({"pulse-dev-001": ("r1", 100), "pulse-dev-002": ("r1", 100)})
    feed(w, [("pulse-dev-001", "r1", 106, ts(106, 0)),
             ("pulse-dev-002", "r1", 106, ts(106, 400))])
    out = w.finalize("r1")["r1"]["missing"]
    assert out == {"pulse-dev-001": [101, 105], "pulse-dev-002": [101, 105]}


def test_no_gap_still_writes_a_record():
    w = window({"pulse-dev-001": ("r1", 100)})
    feed(w, [("pulse-dev-001", "r1", 101, ts(101))])
    out = w.finalize("r1")
    assert list(out) == ["r1"]
    assert out["r1"]["missing"] == {} and out["r1"]["missing_events"] == 0
    assert out["r1"]["outage_s"] == 5.0


def test_a_device_not_seen_again_is_bounded_by_not_seen_after():
    w = window({"pulse-dev-001": ("r1", 100), "pulse-dev-002": ("r1", 50)})
    feed(w, [("pulse-dev-001", "r1", 101, ts(101))])
    r = w.finalize("r1")["r1"]
    assert r["devices_not_seen_again"] == 1
    assert r["not_seen_after"] == {"pulse-dev-002": 50}
    assert "pulse-dev-002" not in r["missing"]


def test_an_emulator_restart_puts_the_ranges_in_the_new_run():
    w = window({"pulse-dev-001": ("r1", 100)}, restarted=True)
    feed(w, [("pulse-dev-001", "r2", 4, ts(200))])
    out = w.finalize("r2")
    assert list(out) == ["r2"]                  # nothing of r1 can still be missing
    assert out["r2"]["missing"] == {"pulse-dev-001": [1, 3]}
    assert out["r2"]["devices_seq_restarted"] == 1


def test_a_profile_change_reports_both_runs():
    w = window({"pulse-dev-001": ("r1", 100)})
    feed(w, [("pulse-dev-001", "r2", 4, ts(200))])
    out = w.finalize("r2")
    assert out["r2"]["missing"] == {"pulse-dev-001": [1, 3]}
    assert out["r1"]["not_seen_after"] == {"pulse-dev-001": 100}    # its tail is unknown
    assert out["r1"]["missing"] == {}


def test_a_restarted_device_whose_first_seq_is_1_has_no_range():
    w = window({"pulse-dev-001": ("r1", 100)}, restarted=True)
    feed(w, [("pulse-dev-001", "r2", 1, ts(200))])
    r = w.finalize("r2")["r2"]
    assert r["missing"] == {} and r["devices_seq_restarted"] == 1


def test_only_late_lines_so_far_bounds_the_device_with_not_seen_after():
    w = window({"pulse-dev-001": ("r1", 100), "pulse-dev-002": ("r1", 100)})
    feed(w, [("pulse-dev-002", "r1", 110, ts(110)),
             ("pulse-dev-001", "r1", 99, ts(99))])      # dev-001: only an old late line
    r = w.finalize("r1")["r1"]
    assert r["not_seen_after"] == {"pulse-dev-001": 100}
    assert r["missing"] == {"pulse-dev-002": [101, 109]}


def test_unreadable_lines_are_ignored():
    w = window({"pulse-dev-001": ("r1", 100)})
    w.observe(None, "r1", 5, ts(5), 1000.0)
    w.observe("pulse-dev-001", "r1", None, ts(5), 1000.0)
    w.observe("pulse-dev-001", "r1", 5, None, 1000.0)
    assert w.finalize("r1")["r1"]["not_seen_after"] == {"pulse-dev-001": 100}


# --- found in code review ---------------------------------------------------

def test_an_old_run_straggler_does_not_hide_the_new_run_range():
    # a late old-run line released after the reconnect, next to the new run's
    # fresh lines: the new run's [1, first-1] must still be reported
    w = window({"pulse-dev-000": ("A", 20)})
    feed(w, [("pulse-dev-000", "B", 8, ts(108)),
             ("pulse-dev-000", "A", 19, ts(100)),       # late, old run
             ("pulse-dev-000", "B", 9, ts(109))])
    out = w.finalize("B")
    assert out["B"]["missing"] == {"pulse-dev-000": [1, 7]}
    assert out["B"]["devices_seq_restarted"] == 1
    assert out["A"]["not_seen_after"] == {"pulse-dev-000": 20}


def test_a_run_change_inside_the_window_reports_both_ranges():
    # fresh old-run lines, then the device resets into a new run, all after the reconnect
    w = window({"pulse-dev-000": ("A", 20)})
    feed(w, [("pulse-dev-000", "A", 25, ts(125))])
    feed(w, [("pulse-dev-000", "B", 1, ts(130))], start=1001.0)
    out = w.finalize("B")
    assert out["A"]["missing"] == {"pulse-dev-000": [21, 24]}
    assert out["B"]["devices_seq_restarted"] == 1 and out["B"]["missing"] == {}


def test_a_backlog_longer_than_a_second_keeps_the_cut_at_its_oldest_line():
    # 2 s passed between connect and the first read: the first chunk holds 2 s of
    # fresh lines, all of them made after the registration
    w = gaps.GapWindow({"pulse-dev-001": ("r1", 50)}, OUTAGE, first_line_at=1002.0,
                       connected_at=1000.0)
    feed(w, [("pulse-dev-001", "r1", 61, ts(161)), ("pulse-dev-001", "r1", 62, ts(162)),
             ("pulse-dev-001", "r1", 63, ts(163))], start=1002.0)
    assert w.finalize("r1")["r1"]["missing"] == {"pulse-dev-001": [51, 60]}


def test_after_an_emulator_restart_a_device_that_is_gone_is_not_reported():
    w = window({"pulse-dev-001": ("A", 9), "pulse-dev-150": ("A", 9)}, restarted=True)
    feed(w, [("pulse-dev-001", "B", 3, ts(200))])
    out = w.finalize("B")
    assert list(out) == ["B"]
    assert out["B"]["not_seen_after"] == {} and out["B"]["devices_not_seen_again"] == 0


BAD_TS = b"2026-99-99T10:00:00.000Z"    # matches TS_RE, not a date


def test_a_ts_that_does_not_parse_does_not_move_the_cut():
    # the bad line is in the probe; the cut stays on the fresh lines
    w = window({"pulse-dev-001": ("r1", 100)})
    feed(w, [("pulse-dev-001", "r1", 104, BAD_TS),
             ("pulse-dev-001", "r1", 106, ts(106)),
             ("pulse-dev-001", "r1", 103, ts(103))])    # late, older ts
    feed(w, [("pulse-dev-001", "r1", 108, ts(108))], start=1001.0)
    assert w.fresh_from == ts(106)
    assert w.finalize("r1")["r1"]["missing"] == {"pulse-dev-001": [101, 105]}


def test_a_ts_that_does_not_parse_does_not_shorten_a_window_that_ends_in_the_probe():
    w = window({"pulse-dev-001": ("r1", 100)})
    feed(w, [("pulse-dev-001", "r1", 106, ts(106)),     # fresh
             ("pulse-dev-001", "r1", 104, BAD_TS),
             ("pulse-dev-001", "r1", 103, ts(103))])    # late, older ts
    assert w.finalize("r1")["r1"]["missing"] == {"pulse-dev-001": [101, 105]}
