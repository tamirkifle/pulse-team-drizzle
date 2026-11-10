"""PRC-05: give every expected seq of a run exactly one outcome (ADR-0002).

Pure Python, so unit tests run without a database (tests/unit/test_outcomes.py).
reconcile.py loads a run's evidence into a RunEvidence and calls classify().

Expected seqs: per device, 1 up to the highest seq any source shows for it (POST
/profile and an emulator restart start every device at 1, raw-events.md "Runs"), or
up to `upto[device]` during a run, so in-flight seqs are not counted (L-recon-live).

Order, first match wins. Stored, DLQ, dropout, gap is the Draft proposal in
ingest-ledger.md "Open for Processing"; the rest follow from ADR-0002's definitions:

    stored        O8_recovered (origin dlq_replay), O2_stored_late, O1_stored
    DLQ           O3_dlq: a dlq_events row for (device, seq), or a corrupt entry's
                  seq_replaced with an unreadable-seq DLQ row of that device
    raw, no row   pipeline_loss: in raw-events but neither stored nor in the DLQ
    dropout       O4_dropout: first_missing_seq .. last_missing_seq
    gap           O5_connection_gap: inside a ledger gap's `missing` range, or a held
                  late event released during an outage (same proposal)
    reset         O7_discarded_by_reset: held late, and a reset came after it was held
                  and before its release (T2.6)
    otherwise     unexplained

O6 (warm-up) is not produced here: a run's seqs start at 1, and the seqs a late
connect missed are in the connector's gap record (O5).
"""
from dataclasses import dataclass, field
from itertools import chain

O1, O2, O3, O4, O5, O7, O8 = (
    "O1_stored", "O2_stored_late", "O3_dlq", "O4_dropout", "O5_connection_gap",
    "O7_discarded_by_reset", "O8_recovered")
PIPELINE_LOSS, UNEXPLAINED = "pipeline_loss", "unexplained"
FAILURES = (PIPELINE_LOSS, UNEXPLAINED)


@dataclass
class RunEvidence:
    """Everything reconciliation knows about one run. Times are epoch ms."""
    stored: dict = field(default_factory=dict)       # (device, seq) -> (is_late, origin)
    dlq: dict = field(default_factory=dict)          # (device, seq) -> dlq_id
    dlq_no_seq: dict = field(default_factory=dict)   # device -> [dlq_id, ...], seq unreadable
    raw: set = field(default_factory=set)            # (device, seq) seen in raw-events (or a RawView)
    corrupt: list = field(default_factory=list)      # (anomaly_id, device, seq_replaced)
    dropouts: list = field(default_factory=list)     # (anomaly_id, device, first, last or None)
    gaps: list = field(default_factory=list)         # (gap_id, {device: [lo, hi]}, start_ms, end_ms)
    held: list = field(default_factory=list)         # (anomaly_id, device, seq, held_ms, release_ms)
    resets: list = field(default_factory=list)       # reset times, ms
    upto: dict = None                                # device -> last seq to check; None: all


def expected(ev):
    """{device: highest expected seq}, from every source that names a seq."""
    top = {}

    def see(device, seq):
        if device is not None and seq is not None and seq > top.get(device, 0):
            top[device] = seq

    for d, s in chain(ev.stored, ev.dlq, ev.raw):   # raw can be large: no copy
        see(d, s)
    for _, d, s in ev.corrupt:
        see(d, s)
    for _, d, first, last in ev.dropouts:
        see(d, last if last is not None else first)
    for _, missing, _, _ in ev.gaps:
        for d, (lo, hi) in missing.items():
            see(d, hi)
    for _, d, s, _, _ in ev.held:
        see(d, s)
    if ev.upto is not None:
        top = {d: min(s, ev.upto[d]) for d, s in top.items() if d in ev.upto}
    return top


def classify(ev):
    """{(device, seq): (outcome, evidence)} for every expected seq of the run."""
    # A corrupt entry whose line had no readable seq: pair it with one of the device's
    # unreadable-seq DLQ rows, oldest first, so each DLQ row explains one seq.
    spare = {d: list(ids) for d, ids in ev.dlq_no_seq.items()}
    dlq = dict(ev.dlq)
    for anomaly_id, d, s in ev.corrupt:
        if (d, s) not in dlq and spare.get(d):
            dlq[(d, s)] = spare[d].pop(0)

    resets = sorted(ev.resets)

    out = {}
    for d, top in expected(ev).items():
        for s in range(1, top + 1):
            out[(d, s)] = _one(ev, dlq, resets, d, s)
    return out


def _one(ev, dlq, resets, d, s):
    """The outcome of one seq, first match wins (see the module docstring)."""
    if (d, s) in ev.stored:
        is_late, origin = ev.stored[(d, s)]
        if origin == "dlq_replay":
            return O8, dlq.get((d, s))
        return (O2 if is_late else O1), None
    if (d, s) in dlq:
        return O3, dlq[(d, s)]
    if (d, s) in ev.raw:
        return PIPELINE_LOSS, None
    for anomaly_id, dev, first, last in ev.dropouts:
        if dev == d and s >= first and (last is None or s <= last):
            return O4, anomaly_id
    for gap_id, missing, _, _ in ev.gaps:
        lo, hi = missing.get(d, (0, -1))
        if lo <= s <= hi:
            return O5, gap_id
    for anomaly_id, dev, seq, held_ms, release_ms in ev.held:
        if dev == d and seq == s:
            for gap_id, _, start_ms, end_ms in ev.gaps:
                if start_ms <= release_ms <= end_ms:
                    return O5, gap_id
            if any(held_ms <= r < release_ms for r in resets):
                return O7, anomaly_id
    return UNEXPLAINED, None


def coverage(ev, outcomes):
    """{anomaly_id: 'seen' | 'not_seen'} for entries that name a device and seq.

    not_seen when the anomaly's seq fell in a connection gap (T2.7), so we could not
    have observed it.
    """
    named = [(a, d, s) for a, d, s in ev.corrupt]
    named += [(a, d, first) for a, d, first, _ in ev.dropouts]
    named += [(a, d, s) for a, d, s, _, _ in ev.held]
    return {a: ("not_seen" if outcomes.get((d, s), (None,))[0] == O5 else "seen")
            for a, d, s in named}


def unexplained(outcomes):
    """Pipeline loss plus unexplained: the count that must be 0 (database.md queries)."""
    return sum(1 for outcome, _ in outcomes.values() if outcome in FAILURES)
