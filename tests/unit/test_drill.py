"""REL-04: the pure checks behind make f1 and make f2 (src/reliability-devops/drills/drill.py)."""
import pathlib, sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import ROOT, load

drill = load(ROOT / "src" / "reliability-devops" / "drills" / "drill.py", "drill")


def corrupt(mode, device, seq):
    return {"mode": mode, "device_id": device, "seq_replaced": seq}


def test_out_of_range_matches_on_device_and_seq():
    events = [corrupt("out_of_range", "pulse-dev-004", 7)]
    assert drill.match_corrupt(events, [("pulse-dev-004", 7, "out_of_range")]) == []
    assert drill.match_corrupt(events, [("pulse-dev-004", 8, "out_of_range")]) == events


def test_malformed_takes_a_seqless_row_of_its_device():
    """A malformed line has no readable seq, but the byte scan still finds its device."""
    events = [corrupt("malformed", "pulse-dev-005", 9)]
    assert drill.match_corrupt(events, [("pulse-dev-005", None, "malformed_json")]) == []
    assert drill.match_corrupt(events, [("pulse-dev-006", None, "malformed_json")]) == events


def test_each_dlq_row_is_used_once():
    """Two malformed lines from one device need two rows, not one row counted twice."""
    events = [corrupt("malformed", "pulse-dev-005", 9), corrupt("malformed", "pulse-dev-005", 10)]
    missing = drill.match_corrupt(events, [("pulse-dev-005", None, "malformed_json")])
    assert missing == [events[1]]


def test_renamed_rows_do_not_count_as_corrupt():
    """A missing_field row for another seq must not cover a corrupt event."""
    events = [corrupt("out_of_range", "pulse-dev-001", 3)]
    assert drill.match_corrupt(events, [("pulse-dev-001", 4, "missing_field")]) == events


def test_lag_threshold_is_two_checkpoints_at_the_ingest_rate():
    assert drill.lag_threshold(None) == 100
    assert drill.lag_threshold(143) == 2 * 143 * 10 + 100


def test_summarize_skips_runs_without_the_timing():
    runs = [{"detect_s": 1.0, "recovery_s": None}, {"detect_s": 3.0}, {"detect_s": 2.0}]
    out = drill.summarize(runs, ["detect_s", "recovery_s"])
    assert out == {"detect_s": {"min": 1.0, "median": 2.0, "max": 3.0, "n": 3}}


def test_control_record_ts():
    assert drill.epoch("1970-01-01T00:00:01.250Z") == 1.25
