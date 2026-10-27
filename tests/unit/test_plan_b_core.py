"""
PRC-09: the ADR-0002 late and gap rules that the Spark and PyFlink jobs share.

Run in plain Python, in arrival order, the core must already give the expected
result on the PRC-09 input. Then any engine mismatch is the engine's plumbing.
"""
import json, pathlib, sys
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import load, ROOT

HERE = ROOT / "src" / "processing" / "plan-b-readiness"
sys.path.insert(0, str(HERE))  # make_samples imports nothing from here, the jobs import adr0002
core = load(HERE / "adr0002.py", "adr0002")
samples = load(HERE / "make_samples.py", "make_samples_under_test")
checker = load(HERE / "check.py", "check_under_test")

KEY = ("emu-1", "r1", "pulse-dev-001")


def ev(seq, second, **over):
    """An event with this seq and ts = 12:00:00 + second. Its place in a list is its arrival."""
    return dict(seq=seq, ts=f"2026-10-01T12:00:{second:06.3f}Z", line_no=seq, **over)


def run(events):
    """Feed events to one key's state in list order. Returns the final state and all records."""
    state, out = core.new_state(), []
    for e in events:
        out += core.on_event(state, KEY, e)
    return state, out


def kinds(out, kind):
    """Only the records of one kind: event, gap or gap_fill."""
    return [r for r in out if r["kind"] == kind]


def test_in_order_stream_has_no_flags():
    """1 Hz, in order: nothing late, no duplicate, no gap."""
    _, out = run(ev(s, s) for s in range(1, 30))
    assert not kinds(out, "gap") and not any(r["is_late"] or r["is_duplicate"] for r in kinds(out, "event"))


def test_late_inside_bound_fills_its_gap_quietly():
    """Seq 5 arrives after seq 11, about 6 s late, like the emulator's late events.

    Inside the 10 s bound: not late, and its gap fills before it is reported.
    """
    order = [ev(s, s) for s in range(1, 5)] + [ev(s, s) for s in range(6, 12)] + [ev(5, 5)] + [ev(s, s) for s in range(12, 30)]
    _, out = run(order)
    late = [r for r in kinds(out, "event") if r["seq"] == 5][0]
    assert not late["is_late"]
    assert not kinds(out, "gap") and not kinds(out, "gap_fill")


def test_late_past_bound_is_kept_flagged_and_fills_a_reported_gap():
    """Seq 5 arrives after seq 17, about 12 s late: past the bound.

    It is kept with is_late, its gap was already reported, and a gap_fill follows.
    """
    order = [ev(s, s) for s in range(1, 5)] + [ev(s, s) for s in range(6, 18)] + [ev(5, 5)] + [ev(s, s) for s in range(18, 30)]
    _, out = run(order)
    late = [r for r in kinds(out, "event") if r["seq"] == 5][0]
    assert late["is_late"]
    assert [(g["first_missing_seq"], g["last_missing_seq"]) for g in kinds(out, "gap")] == [(5, 5)]
    assert [f["seq"] for f in kinds(out, "gap_fill")] == [5]


def test_gap_is_reported_once_the_watermark_passes_the_revealing_event():
    """Seqs 3-5 never come. Seq 6 reveals the gap at 12:00:16.

    The gap is reported when the watermark reaches 12:00:16, that is when max ts is
    12:00:26, and then moves from pending to confirmed.
    """
    order = [ev(s, s) for s in range(1, 3)] + [ev(s, s + 10) for s in range(6, 20)]
    state, out = run(order)
    gap = kinds(out, "gap")[0]
    assert (gap["first_missing_seq"], gap["last_missing_seq"]) == (3, 5)
    assert gap["confirmed_at_watermark"] == "2026-10-01T12:00:16.000Z"
    assert state["pending"] == [] and state["confirmed"] == [[3, 5]]


def test_gap_still_pending_until_the_watermark_passes():
    """The key stops 1 s after the gap, so its own watermark never reaches it.

    The gap stays pending, next_deadline gives the timer time, and advance at that
    time (what an engine timer does) reports it.
    """
    state, out = run([ev(1, 1), ev(2, 2), ev(6, 16), ev(7, 17)])
    assert not kinds(out, "gap")
    assert core.next_deadline(state) == core.ts_ms("2026-10-01T12:00:16.000Z")
    assert [g["first_missing_seq"] for g in core.advance(state, KEY, core.next_deadline(state))] == [3]


def test_partial_fill_splits_the_gap():
    """Gap 2-4, then seq 3 arrives: two gaps are reported, 2 and 4."""
    order = [ev(1, 1), ev(5, 5), ev(3, 3)] + [ev(s, s) for s in range(6, 20)]
    _, out = run(order)
    assert [(g["first_missing_seq"], g["last_missing_seq"]) for g in kinds(out, "gap")] == [(2, 2), (4, 4)]


def test_resend_is_a_duplicate_not_a_gap():
    """Seq 2 sent again after seq 3: flagged as a duplicate, kept, and no gap."""
    _, out = run([ev(1, 1), ev(2, 2), ev(3, 3), ev(2, 2), ev(4, 4)])
    assert [r["seq"] for r in kinds(out, "event") if r["is_duplicate"]] == [2]
    assert not kinds(out, "gap")


def test_state_survives_json():
    """The state round-trips through JSON unchanged, as the Spark job stores it."""
    state, _ = run([ev(1, 1), ev(4, 4)])
    assert json.loads(json.dumps(state)) == state


def test_reference_run_on_the_prc09_input_passes_check():
    """The whole PRC-09 input through the rule in plain Python passes check.py.

    So when an engine fails the same check, the cause is the engine's plumbing.
    """
    samples.main()
    expected = json.loads((HERE / "input" / "expected.json").read_text())
    states, out = {}, []
    for line in (HERE / "input" / "arrivals.jsonl").read_text().splitlines():
        e = json.loads(line)
        key = (e["source_id"], e["run_id"], e["device_id"])
        out += core.on_event(states.setdefault(key, core.new_state()), key, e)
    failed = [(n, d) for n, ok, d in checker.check(out, expected) if not ok]
    assert not failed, failed
