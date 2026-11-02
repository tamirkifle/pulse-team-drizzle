"""PRC-03: the late, duplicate and gap rule for one key (src/processing/job/quality.py)."""
import pathlib, sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import ROOT, load

JOB = ROOT / "src" / "processing" / "job"
db_rows = load(JOB / "db_rows.py", "db_rows")
quality = load(JOB / "quality.py", "quality")

T0 = 1_800_000_000_000  # an event time in ms; tests give offsets from it in seconds


def ts(offset_s):
    return db_rows.ms_to_ts(T0 + int(offset_s * 1000))


def ms(offset_s):
    return T0 + int(offset_s * 1000)


def run(events):
    """Feed (seq, offset_s) events to one key. Returns each event's (store, late, rows)."""
    state = quality.new_state()
    return [quality.on_event(state, seq, ts(offset)) for seq, offset in events]


def all_rows(results):
    return [row for _, _, rows in results for row in rows]


def test_in_order_events_are_stored_with_no_rows():
    results = run([(1, 0), (2, 1), (3, 2)])
    assert [(store, late) for store, late, _ in results] == [(True, False)] * 3
    assert all_rows(results) == []


def test_late_event_is_stored_flagged_and_gets_a_late_row():
    """15 s behind the key's max ts: stored, is_late, one `late` row at its own ts."""
    results = run([(1, 0), (2, 20), (3, 5)])
    assert results[2] == (True, True, [(3, "late", ms(5))])


def test_late_within_10_s_is_not_late():
    """4–8 s late is normal and inside the bound."""
    results = run([(1, 0), (3, 10), (2, 2)])
    assert results[2][:2] == (True, False)
    assert all_rows(results) == []


def test_duplicate_is_not_stored_and_gets_one_row():
    results = run([(1, 0), (2, 1), (2, 1)])
    assert results[2] == (False, False, [(2, "duplicate", ms(1))])


def test_duplicate_of_the_first_event():
    assert run([(1, 0), (1, 0)])[1] == (False, False, [(1, "duplicate", ms(0))])


def test_gap_filled_within_10_s_gets_no_row():
    """5 then 7, and 6 arrives 4 s later: normal out-of-order."""
    results = run([(5, 0), (7, 2), (6, 6), (8, 20)])
    assert all(store for store, _, _ in results)
    assert all_rows(results) == []


def test_gap_waits_until_the_watermark_passes_the_revealing_event():
    """5 then 15: 6–14 are written as gap_pending once max ts reaches 15's ts + 10 s.

    detected_at is the ts of seq 15, the event that revealed the gap.
    """
    results = run([(5, 0), (15, 10), (16, 19.999), (17, 20)])
    assert all_rows(results[:3]) == []
    assert results[3][2] == [(seq, "gap_pending", ms(10)) for seq in range(6, 15)]


def test_seq_arriving_after_gap_pending_gets_gap_closed():
    """The gap_pending row stays; a new gap_closed row is added. 12 s late, so also late."""
    results = run([(5, 0), (7, 2), (8, 13), (6, 1)])
    assert results[2][2] == [(6, "gap_pending", ms(2))]
    assert results[3] == (True, True, [(6, "gap_closed", ms(1)), (6, "late", ms(1))])


def test_gap_closed_for_one_seq_in_the_middle_keeps_the_rest_missing():
    state = quality.new_state()
    for seq, offset in [(5, 0), (10, 5), (11, 20)]:
        quality.on_event(state, seq, ts(offset))
    assert quality.on_event(state, 8, ts(3))[2] == [(8, "gap_closed", ms(3)), (8, "late", ms(3))]
    assert quality.on_event(state, 8, ts(3))[:2] == (False, False)      # now a duplicate
    assert quality.on_event(state, 7, ts(2))[2][0] == (7, "gap_closed", ms(2))


def test_dropout_gets_gap_pending_only():
    """A dropout's seqs never arrive: gap_pending rows and nothing else."""
    events = [(1, 0), (2, 1), (14, 13)] + [(s, s - 1) for s in range(15, 30)]
    rows = all_rows(run(events))
    assert rows == [(seq, "gap_pending", ms(13)) for seq in range(3, 14)]


def test_gap_is_never_confirmed_if_the_device_stops():
    """The documented limit: no later event, no watermark move, no gap_pending row."""
    assert all_rows(run([(5, 0), (15, 10), (16, 11)])) == []


def test_seqs_below_the_first_one_seen_are_stored_not_duplicates_or_gaps():
    """A late connect or an out-of-order start: seqs below the first are new, not repeats."""
    results = run([(10, 5), (11, 6), (8, 3), (9, 4), (12, 20)])
    assert all(store for store, _, _ in results)
    assert all_rows(results) == []
    state = quality.new_state()
    for seq, offset in [(10, 5), (8, 3)]:
        quality.on_event(state, seq, ts(offset))
    assert quality.on_event(state, 8, ts(3))[:2] == (False, False)


def test_reprocessing_gives_the_same_rows():
    """After a restart from a checkpoint, the same events give the same rows and keys."""
    events = [(1, 0), (3, 1), (3, 1), (4, 12), (2, 0.5), (6, 30)]
    assert all_rows(run(events)) == all_rows(run(events))


def test_state_survives_a_json_round_trip():
    """The job stores the state as JSON between events."""
    import json
    state = quality.new_state()
    for seq, offset in [(5, 0), (9, 1), (10, 12)]:
        quality.on_event(state, seq, ts(offset))
        state = json.loads(json.dumps(state))
    assert quality.on_event(state, 7, ts(0.5))[2][0] == (7, "gap_closed", ms(0.5))
