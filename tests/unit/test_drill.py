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


# ---- F1 recovery (ING-06)

def test_with_renames_adds_the_f1_aliases_and_raises_the_version():
    """valid-events.md#rules: raise `version` with every change."""
    assert drill.with_renames({"version": 0, "aliases": {}}) == {
        "version": 1, "aliases": {"hr_bpm": "heart_rate_bpm", "spo2": "spo2_pct"}}
    kept = drill.with_renames({"version": 4, "aliases": {"temp": "temp_c"}})
    assert kept["version"] == 5 and kept["aliases"]["temp"] == "temp_c"


def test_renamed_keys_are_the_missing_field_rows_only():
    rows = [("pulse-dev-001", 7, "missing_field"), ("pulse-dev-001", 8, "out_of_range"),
            ("pulse-dev-002", None, "malformed_json"), ("pulse-dev-003", 9, "missing_field")]
    assert drill.renamed_keys(rows) == {("pulse-dev-001", 7), ("pulse-dev-003", 9)}


def f1_result(**kw):
    r = {"detect_s": 1.2, "corrupt_injected": 50, "corrupt_in_dlq": 50, "stored_during_burst": 1400,
         "fresh_after_revert_s": 0.5, "recovery_s": 40.0, "replay_exit": 0, "corrupt_replayed": 0}
    r.update(kw)
    return r


def test_f1_passes_only_with_recovery():
    assert drill.passed("f1", f1_result())
    assert not drill.passed("f1", f1_result(recovery_s=None))       # a renamed row not stored
    assert not drill.passed("f1", f1_result(replay_exit=1))         # a delivery failed twice
    assert not drill.passed("f1", f1_result(corrupt_replayed=3))    # --reason did not hold
    assert not drill.passed("f1", f1_result(corrupt_in_dlq=49))


def test_entries_after_survives_an_emulator_restart():
    """The counter restarts with the emulator while the file keeps old lines, so ids repeat."""
    old = [{"anomaly_id": f"a-{i:04d}", "tag": "old"} for i in range(1, 9)]
    new = [{"anomaly_id": f"a-{i:04d}", "tag": "new"} for i in range(1, 5)]
    after = drill.entries_after(old + new, 2)
    assert [e["anomaly_id"] for e in after] == ["a-0003", "a-0004"]
    assert {e["tag"] for e in after} == {"new"}
    assert drill.entries_after(old, 99) == []
