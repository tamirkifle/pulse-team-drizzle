"""PRC-05: give every expected seq of a run exactly one outcome (ADR-0002).

Pure Python, so unit tests run without a database (tests/unit/test_outcomes.py).
reconcile.py loads a run's evidence into a RunEvidence and calls classify().

Expected seqs: per device, 1 up to the highest seq any source shows for it (POST
/profile and an emulator restart start every device at 1, raw-events.md "Runs"), or
up to `upto[device]` during a run, so in-flight seqs are not counted (L-recon-live).
`upto` is the highest seq that reached raw-events before the settle horizon (Horizon),
so seqs that reached Kafka but were not stored count during F2 (dashboards.md).
Expected devices: pulse-dev-001 up to the run's profile `device_count`
(devices_of); a device no source names is expected at seq 1, so it cannot pass as 0.

Order, first match wins. Stored, DLQ, dropout, gap is the Draft proposal in
ingest-ledger.md "Open for Processing"; the rest follow from ADR-0002's definitions:

    stored        O8_recovered (origin dlq_replay), O2_stored_late, O1_stored
    DLQ           O3_dlq: a dlq_events row for (device, seq), or a `malformed`
                  corrupt entry's seq_replaced, outside every gap range, with an
                  unreadable-seq DLQ row of that device (T2.7)
    raw, no row   pipeline_loss: in raw-events but neither stored nor in the DLQ
    dropout       O4_dropout: first_missing_seq .. last_missing_seq
    gap           O5_connection_gap: inside a ledger gap's `missing` range; for a
                  device in `not_seen_after`, above `last` and below its next dropout's
                  first_missing_seq (ingest-ledger.md "Consumers"); or a held late
                  event released during an outage (same proposal)
    reset         O7_discarded_by_reset: held late, and a reset came after it was held
                  and before its release (T2.6)
    otherwise     unexplained

O6 (warm-up) is not produced here: a run's seqs start at 1, and the seqs a late
connect missed are in the connector's gap record (O5).
"""
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime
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
    corrupt: list = field(default_factory=list)      # (anomaly_id, device, seq_replaced, mode)
    dropouts: list = field(default_factory=list)     # (anomaly_id, device, first, last or None)
    gaps: list = field(default_factory=list)         # (gap_id, {device: [lo, hi]}, start_ms, end_ms)
    unbounded: list = field(default_factory=list)    # (gap_id, device, last): a gap's not_seen_after
    held: list = field(default_factory=list)         # (anomaly_id, device, seq, held_ms, release_ms)
    resets: list = field(default_factory=list)       # reset times, ms
    upto: dict = None                                # device -> last seq to check; None: all
    devices: list = None                             # the run's devices (devices_of); None: unknown


def expected(ev):
    """{device: highest expected seq}, from every source that names a seq."""
    top = {}

    def see(device, seq):
        if device is not None and seq is not None and seq > top.get(device, 0):
            top[device] = seq

    for d, s in chain(ev.stored, ev.dlq, ev.raw):   # raw can be large: no copy
        see(d, s)
    for _, d, s, _ in ev.corrupt:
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
    for d in ev.devices or ():
        top.setdefault(d, 1)   # nothing names it: its seq 1 is unexplained, not silently absent
    return top


def classify(ev):
    """{(device, seq): (outcome, evidence)} for every expected seq of the run."""
    # A not_seen_after device is bounded by its next dropout: the seqs between are O5.
    bounded = []
    for gap_id, d, last in ev.unbounded:
        firsts = [first for _, dev, first, _ in ev.dropouts if dev == d and first > last]
        if firsts:
            bounded.append((gap_id, d, last + 1, min(firsts) - 1))

    def in_gap(d, s):
        return (any(lo <= s <= hi for _, missing, _, _ in ev.gaps
                    for lo, hi in [missing.get(d, (0, -1))])
                or any(dev == d and lo <= s <= hi for _, dev, lo, hi in bounded))

    # A malformed line has no readable seq: pair its corrupt entry with one of the
    # device's unreadable-seq DLQ rows, oldest first, so each DLQ row explains one seq.
    # An out_of_range line kept its seq, and an entry inside a gap was never received,
    # so neither may take a row (T2.7).
    spare = {d: list(ids) for d, ids in ev.dlq_no_seq.items()}
    dlq = dict(ev.dlq)
    for anomaly_id, d, s, mode in ev.corrupt:
        if mode == "malformed" and (d, s) not in dlq and not in_gap(d, s) and spare.get(d):
            dlq[(d, s)] = spare[d].pop(0)

    resets = sorted(ev.resets)

    out = {}
    for d, top in expected(ev).items():
        for s in range(1, top + 1):
            out[(d, s)] = _one(ev, dlq, resets, bounded, d, s)
    return out


def _one(ev, dlq, resets, bounded, d, s):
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
    for gap_id, dev, lo, hi in bounded:
        if dev == d and lo <= s <= hi:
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
    named = [(a, d, s) for a, d, s, _ in ev.corrupt]
    named += [(a, d, first) for a, d, first, _ in ev.dropouts]
    named += [(a, d, s) for a, d, s, _, _ in ev.held]
    return {a: ("not_seen" if outcomes.get((d, s), (None,))[0] == O5 else "seen")
            for a, d, s in named}


def unexplained(outcomes):
    """Pipeline loss plus unexplained: the count that must be 0 (database.md queries)."""
    return sum(1 for outcome, _ in outcomes.values() if outcome in FAILURES)


def devices_of(entries, start_ms):
    """The run's devices, pulse-dev-001 up to its profile's device_count, or None.

    The profile in force is the newest `profile` entry (POST /profile writes one just
    before the run starts) or emulator `stream_started` at or before the run's start.
    stream_started names the profile but not its count, so that gives None.
    """
    newest = None
    for e in entries:
        det = e.get("details") or {}
        if (e.get("scenario") == "profile" or det.get("event") == "stream_started") \
                and _ms(e["ts"]) <= start_ms:
            if newest is None or _ms(e["ts"]) >= _ms(newest["ts"]):
                newest = e
    n = ((newest or {}).get("details") or {}).get("device_count")
    return [f"pulse-dev-{i:03d}" for i in range(1, int(n) + 1)] if n else None


def _ms(iso):
    return int(datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp() * 1000)


class Horizon:
    """Per device, the highest seq that reached raw-events before a cutoff (L-recon-live).

    Samples are kept per whole second of arrival (the Kafka timestamp), and only those
    still needed for a cutoff settle_ms before the newest arrival, so a device holds
    about settle_ms / 1000 samples however long the run.
    """

    def __init__(self, settle_ms):
        self.settle_ms, self.samples = settle_ms, {}   # device -> deque of (second, max seq)

    def add(self, device, seq, arrival_ms):
        dq = self.samples.setdefault(device, deque())
        sec, top = arrival_ms // 1000, max(seq, dq[-1][1] if dq else 0)
        if dq and dq[-1][0] >= sec:
            dq[-1] = (dq[-1][0], top)   # same second (or a clock step back): raise its max
        else:
            dq.append((sec, top))
        while len(dq) >= 2 and (dq[1][0] + 1) * 1000 <= arrival_ms - self.settle_ms:
            dq.popleft()

    def upto(self, cutoff_ms):
        """{device: highest seq whose whole arrival second is before cutoff_ms}."""
        out = {}
        for d, dq in self.samples.items():
            done = [top for sec, top in dq if (sec + 1) * 1000 <= cutoff_ms]
            if done:
                out[d] = done[-1]
        return out
