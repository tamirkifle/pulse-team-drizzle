"""PRC-05: every expected seq of a run gets exactly one outcome (ADR-0002)."""
import pathlib, sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import ROOT, load

oc = load(ROOT / "src" / "processing" / "reconciliation" / "outcomes.py", "outcomes")
D = "pulse-dev-007"


def run(**kw):
    """A RunEvidence where seqs 1..10 of D are stored on time, then changed by kw."""
    ev = oc.RunEvidence(stored={(D, s): (False, "live") for s in range(1, 11)})
    for k, v in kw.items():
        setattr(ev, k, v)
    return ev


def without(ev, *seqs):
    """Remove seqs of D from stored, as if they never reached telemetry."""
    for s in seqs:
        ev.stored.pop((D, s))
    return ev


def outcome(ev, seq):
    return oc.classify(ev)[(D, seq)]


def test_every_expected_seq_gets_one_outcome():
    """1 up to the highest seq any source names, with no hole and no extra seq."""
    ev = without(run(gaps=[("g1", {D: [12, 14]}, 0, 0)]), 4)
    got = oc.classify(ev)
    assert sorted(s for _, s in got) == list(range(1, 15))


def test_stored_on_time_late_and_recovered():
    ev = run()
    ev.stored[(D, 2)] = (True, "live")
    ev.stored[(D, 3)] = (False, "dlq_replay")
    ev.dlq[(D, 3)] = "dlq-3"
    assert outcome(ev, 1) == (oc.O1, None)
    assert outcome(ev, 2) == (oc.O2, None)
    assert outcome(ev, 3) == (oc.O8, "dlq-3")


def test_dlq_by_seq_and_by_seq_replaced():
    """A readable seq matches its DLQ row; an unreadable one matches through seq_replaced."""
    ev = without(run(dlq={(D, 4): "dlq-4"}, dlq_no_seq={D: ["dlq-x"]},
                     corrupt=[("a-1", D, 4, "out_of_range"), ("a-2", D, 5, "malformed")]), 4, 5)
    assert outcome(ev, 4) == (oc.O3, "dlq-4")
    assert outcome(ev, 5) == (oc.O3, "dlq-x")


def test_one_unreadable_dlq_row_explains_one_seq():
    ev = without(run(dlq_no_seq={D: ["dlq-x"]},
                     corrupt=[("a-1", D, 4, "malformed"), ("a-2", D, 5, "malformed")]), 4, 5)
    assert outcome(ev, 4) == (oc.O3, "dlq-x")
    assert outcome(ev, 5) == (oc.UNEXPLAINED, None)


def test_dropout_uses_first_and_last_missing_seq():
    ev = without(run(dropouts=[("a-3", D, 6, 7)]), 6, 7, 8)
    assert outcome(ev, 6) == (oc.O4, "a-3")
    assert outcome(ev, 7) == (oc.O4, "a-3")
    assert outcome(ev, 8) == (oc.UNEXPLAINED, None)


def test_dropout_still_open_at_run_end():
    """No source names a seq after first_missing_seq, so the silent tail is not expected."""
    ev = without(run(dropouts=[("a-3", D, 9, None)]), 9, 10)
    got = oc.classify(ev)
    assert got[(D, 9)] == (oc.O4, "a-3") and (D, 10) not in got


def test_connection_gap_range():
    ev = without(run(gaps=[("g1", {D: [8, 9]}, 0, 0)]), 8, 9)
    assert outcome(ev, 8) == (oc.O5, "g1")


def test_reset_with_late_pending_is_o7():
    """T2.6: held at 1000, release at 6000, reset at 1500: discarded, not unexplained."""
    ev = without(run(held=[("a-4", D, 9, 1000, 6000)], resets=[1500]), 9)
    assert outcome(ev, 9) == (oc.O7, "a-4")


def test_reset_before_the_hold_does_not_discard():
    ev = without(run(held=[("a-4", D, 9, 1000, 6000)], resets=[500]), 9)
    assert outcome(ev, 9) == (oc.UNEXPLAINED, None)


def test_late_released_during_an_outage_is_o5():
    """ingest-ledger proposal: released while we were down, so no range holds it."""
    ev = without(run(held=[("a-4", D, 9, 1000, 6000)], gaps=[("g1", {}, 5000, 7000)]), 9)
    assert outcome(ev, 9) == (oc.O5, "g1")


def test_in_raw_but_not_stored_or_dlq_is_pipeline_loss():
    ev = without(run(raw={(D, 5)}, gaps=[("g1", {D: [5, 5]}, 0, 0)]), 5)
    assert outcome(ev, 5) == (oc.PIPELINE_LOSS, None)


def test_stored_wins_over_a_gap_range():
    """A late release can fill a seq inside a gap range: stored first (proposal order)."""
    ev = run(gaps=[("g1", {D: [3, 4]}, 0, 0)])
    assert outcome(ev, 3) == (oc.O1, None)


def test_dropout_wins_over_a_gap_range():
    ev = without(run(dropouts=[("a-3", D, 6, 7)], gaps=[("g1", {D: [6, 9]}, 0, 0)]), 6, 7, 8, 9)
    assert [outcome(ev, s)[0] for s in (6, 7, 8, 9)] == [oc.O4, oc.O4, oc.O5, oc.O5]


def test_upto_skips_in_flight_seqs():
    ev = run(upto={D: 6})
    assert sorted(s for _, s in oc.classify(ev)) == [1, 2, 3, 4, 5, 6]


def test_anomaly_inside_a_gap_is_not_seen():
    """T2.7: a corrupt event sent while we were disconnected is reported not seen."""
    ev = without(run(corrupt=[("a-1", D, 5, "out_of_range"), ("a-2", D, 2, "out_of_range")],
                     dlq={(D, 2): "dlq-2"},
                     gaps=[("g1", {D: [5, 5]}, 0, 0)]), 2, 5)
    got = oc.classify(ev)
    assert got[(D, 5)] == (oc.O5, "g1")
    assert oc.coverage(ev, got) == {"a-1": "not_seen", "a-2": "seen"}


def test_unexplained_counts_pipeline_loss_too():
    ev = without(run(raw={(D, 5)}), 5, 6)
    assert oc.unexplained(oc.classify(ev)) == 2


def test_entry_inside_a_gap_does_not_take_a_dlq_row():
    """T2.7 (#93 review): seq 4 was lost in the outage, seq 9 is malformed after it."""
    for lost in ("out_of_range", "malformed"):
        ev = without(run(dlq_no_seq={D: ["dlq-after"]}, gaps=[("g1", {D: [3, 5]}, 0, 0)],
                         corrupt=[("a-1", D, 4, lost), ("a-2", D, 9, "malformed")]), 3, 4, 5, 9)
        got = oc.classify(ev)
        assert got[(D, 4)] == (oc.O5, "g1")
        assert got[(D, 9)] == (oc.O3, "dlq-after")
        assert oc.coverage(ev, got) == {"a-1": "not_seen", "a-2": "seen"}


def test_out_of_range_never_takes_an_unreadable_row():
    """Its line kept its seq, so only a DLQ row with that seq explains it."""
    ev = without(run(dlq_no_seq={D: ["dlq-x"]}, corrupt=[("a-1", D, 4, "out_of_range")]), 4)
    assert outcome(ev, 4) == (oc.UNEXPLAINED, None)


def test_not_seen_after_is_bounded_by_the_next_dropout():
    """#93 review: not_seen_after 45, dropout from 47: seq 46 is the gap, not unexplained."""
    ev = oc.RunEvidence(stored={(D, s): (False, "live") for s in [*range(1, 46), *range(53, 56)]},
                        dropouts=[("a-3", D, 47, 52)], gaps=[("g1", {}, 0, 0)],
                        unbounded=[("g1", D, 45)])
    got = oc.classify(ev)
    assert got[(D, 46)] == (oc.O5, "g1")
    assert [got[(D, s)][0] for s in (47, 52)] == [oc.O4, oc.O4]


def test_not_seen_after_without_a_dropout_stays_unexplained():
    ev = without(run(gaps=[("g1", {}, 0, 0)], unbounded=[("g1", D, 5)]), 6, 7)
    assert outcome(ev, 6) == (oc.UNEXPLAINED, None)


def test_a_device_nobody_names_is_expected():
    """#93 review: a profile device with no events in the run cannot pass as 0."""
    ev = run(devices=[D, "pulse-dev-008"])
    got = oc.classify(ev)
    assert got[("pulse-dev-008", 1)] == (oc.UNEXPLAINED, None)
    assert oc.unexplained(got) == 1 and (D, 1) in got


def test_devices_of_takes_the_newest_profile_at_or_before_the_start():
    entries = [
        {"ts": "2026-11-16T19:39:03.798Z", "kind": "control", "scenario": "profile",
         "details": {"profile": "soak-200", "device_count": 3}},
        {"ts": "2026-11-16T20:09:09.784Z", "kind": "control", "scenario": "profile",
         "details": {"profile": "normal-10", "device_count": 10}},
    ]
    start = oc._ms("2026-11-16T19:39:03.915Z")
    assert oc.devices_of(entries, start) == ["pulse-dev-001", "pulse-dev-002", "pulse-dev-003"]
    assert oc.devices_of(entries, oc._ms("2026-11-16T19:00:00.000Z")) is None


def test_devices_of_after_an_emulator_restart_is_unknown():
    """stream_started names the profile but not its device_count."""
    entries = [
        {"ts": "2026-11-10T01:00:00.000Z", "kind": "control", "scenario": "profile",
         "details": {"device_count": 200}},
        {"ts": "2026-11-10T02:06:18.702Z", "kind": "lifecycle", "scenario": "normal",
         "details": {"event": "stream_started", "profile": "normal-50"}},
    ]
    assert oc.devices_of(entries, oc._ms("2026-11-10T02:06:22.000Z")) is None


def test_horizon_counts_only_seqs_that_arrived_before_the_cutoff():
    """#93 review: the live horizon comes from raw-events, so it moves while storing stops."""
    h = oc.Horizon(settle_ms=30_000)
    for i in range(100):                 # seq i + 1 arrives at second i
        h.add(D, i + 1, 1_000_000 + i * 1000)
    assert h.upto(1_000_000 + 99_000 - 30_000) == {D: 69}
    assert len(h.samples[D]) <= 32       # bounded by the horizon, not the run's length


def test_horizon_keeps_the_highest_seq_when_a_late_one_arrives():
    h = oc.Horizon(settle_ms=0)
    h.add(D, 10, 5_000)
    h.add(D, 4, 6_000)                   # a late event: lower seq, later arrival
    assert h.upto(7_000) == {D: 10}
