"""
Loss-taxonomy classification.

The project turns on one distinction: a seq gap is not automatically data loss.
It decomposes into dropout (gone at source), malformed (payload destroyed) and
late (recoverable). These tests pin each class to its counter.
"""
import json, pathlib, sys
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import load, ROOT

mon = load(ROOT / "src" / "tools" / "loss-monitor" / "loss_monitor.py", "loss_monitor_under_test")

BASE = {"device_id": "pulse-dev-001", "ts": "2026-10-01T12:00:00.000Z", "seq": 1,
        "heart_rate_bpm": 70.0, "spo2_pct": 98.0, "steps_cumulative": 100,
        "skin_temp_c": 35.0, "battery_pct": 80.0, "activity": "rest"}


def event(**over):
    e = dict(BASE); e.update(over); return json.dumps(e)


def fresh():
    return mon.Monitor()


def test_a_clean_event_is_counted_clean():
    m = fresh(); m.feed(event())
    assert m.good == 1 and m.lost_events == 0 and m.unusable == 0


def test_malformed_line_is_L1_and_unusable():
    m = fresh(); m.feed("NOT-JSON{{{[garbage line from device pulse-dev-007")
    assert m.counts["L1_PARSE_FAIL"] == 1
    assert m.unusable == 1
    assert m.good == 0


def test_seq_gap_counts_exactly_the_missing_events():
    m = fresh()
    m.feed(event(seq=1))
    m.feed(event(seq=5))                 # 2, 3, 4 never arrived
    assert m.counts["L2_SEQ_GAP"] == 1
    assert m.lost_events == 3


def test_consecutive_seq_is_not_a_gap():
    m = fresh()
    for s in (1, 2, 3):
        m.feed(event(seq=s))
    assert m.lost_events == 0
    assert m.counts["L2_SEQ_GAP"] == 0


def test_impossible_value_is_L4():
    m = fresh(); m.feed(event(seq=1, heart_rate_bpm=9999))
    assert m.counts["L4_OUT_OF_RANGE"] == 1
    assert m.range_detail["heart_rate_bpm"] == 1


def test_negative_spo2_is_also_L4():
    m = fresh(); m.feed(event(seq=1, spo2_pct=-50))
    assert m.counts["L4_OUT_OF_RANGE"] == 1


def test_renamed_fields_are_L5_not_an_error():
    """The quiet failure: valid JSON, continuous seq, no parse error."""
    e = dict(BASE)
    e["hr_bpm"] = e.pop("heart_rate_bpm")
    e["spo2"] = e.pop("spo2_pct")
    m = fresh(); m.feed(json.dumps(e))
    assert m.counts["L5_SCHEMA_DRIFT"] == 1
    assert m.counts["L1_PARSE_FAIL"] == 0          # it parsed fine
    assert m.lost_events == 0                             # nothing is missing
    assert m.drift_fields["-heart_rate_bpm"] == 1
    assert m.drift_fields["+hr_bpm"] == 1
    assert m.good == 0                             # but it is not usable


def test_duplicate_device_seq_is_L7():
    m = fresh()
    m.feed(event(seq=1))
    m.feed(event(seq=1))
    assert m.counts["L7_DUP_SEQ"] == 1


def test_gaps_on_different_devices_are_tracked_separately():
    m = fresh()
    m.feed(event(device_id="pulse-dev-001", seq=1))
    m.feed(event(device_id="pulse-dev-002", seq=1))
    m.feed(event(device_id="pulse-dev-001", seq=4))   # 2 lost on dev-001 only
    assert m.lost_events == 2
    assert m.per_device_lost["pulse-dev-001"] == 2
    assert m.per_device_lost["pulse-dev-002"] == 0
