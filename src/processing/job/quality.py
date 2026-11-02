"""PRC-03: the ADR-0002 late, duplicate and gap rule for one key.

Pure Python, so unit tests run without PyFlink (tests/unit/test_quality.py). The job
keeps one state per (source_id, run_id, device_id) and calls on_event for each event,
in arrival order. The state is a plain dict, so the job can store it as JSON.

- **Late.** Below the watermark, the key's max ts before this event minus 10 s
  (db_rows.is_late). Stored with is_late and a `late` row.
- **Duplicate.** A seq this key has already stored. Not stored again; a `duplicate` row.
- **Gap.** A jump in seq leaves the missing seqs waiting. One that arrives within 10 s
  gets no row (normal out-of-order). One still missing once the watermark passes the
  event that revealed it gets a `gap_pending` row. One that arrives after that gets a
  `gap_closed` row; its `gap_pending` row stays.

Every row's detected_at is an event time, never the wall clock: the ts of the event
itself, or for `gap_pending` the ts of the event that revealed the gap. Reprocessing
after a restart then writes the same key, and the insert skips it.

A device that stops within 10 s of revealing a gap never moves its watermark past
it, so that gap gets no `gap_pending` row. Reconciliation still labels those seqs.
"""
from db_rows import LATENESS_S, event_time_ms, is_late

LATE, DUPLICATE, GAP_PENDING, GAP_CLOSED = "late", "duplicate", "gap_pending", "gap_closed"


def new_state():
    """State for a key that has sent nothing yet.

    max_ts:    highest event time seen (ms), the base of the watermark
    low, high: lowest and highest seq seen
    early:     [lo, hi]            seqs below the first one seen, never reported as gaps
                                   (warm-up or a late connect is reconciliation's job)
    pending:   [lo, hi, reveal_ms] missing seqs still inside the 10 s wait
    confirmed: [lo, hi, reveal_ms] missing seqs written as gap_pending
    """
    return {"max_ts": None, "low": None, "high": None,
            "early": [], "pending": [], "confirmed": []}


def _take(ranges, seq):
    """Remove seq from a list of [lo, hi, ...] ranges. True if it was in one.

    A range that loses a seq from its middle is split in two; extra fields are
    copied to both halves.
    """
    for i, r in enumerate(ranges):
        lo, hi = r[0], r[1]
        if lo <= seq <= hi:
            ranges[i:i + 1] = [[a, b] + r[2:] for a, b in ((lo, seq - 1), (seq + 1, hi)) if a <= b]
            return True
    return False


def _confirm(state):
    """Move every pending gap the watermark has passed to confirmed.

    Returns a (seq, kind, detected_at_ms) row for each of its seqs.
    """
    watermark = state["max_ts"] - LATENESS_S * 1000
    rows, keep = [], []
    for lo, hi, reveal in state["pending"]:
        if watermark >= reveal:
            state["confirmed"].append([lo, hi, reveal])
            rows.extend((seq, GAP_PENDING, reveal) for seq in range(lo, hi + 1))
        else:
            keep.append([lo, hi, reveal])
    state["pending"] = keep
    return rows


def on_event(state, seq, ts):
    """Apply one event (its seq and ts string) to the key's state, in arrival order.

    Returns (store, late, rows): whether to store the event in telemetry, its is_late
    (always False for a duplicate, which is not stored), and the quality_events rows
    as (seq, kind, detected_at_ms).
    """
    ts_ms = event_time_ms(ts)
    late = is_late(ts_ms, state["max_ts"])
    rows = []

    if state["high"] is None:
        state["low"] = state["high"] = seq
    elif seq > state["high"]:
        if seq > state["high"] + 1:
            state["pending"].append([state["high"] + 1, seq - 1, ts_ms])
        state["high"] = seq
    elif seq < state["low"]:
        if seq < state["low"] - 1:
            state["early"].append([seq + 1, state["low"] - 1])
        state["low"] = seq
    elif _take(state["pending"], seq) or _take(state["early"], seq):
        pass
    elif _take(state["confirmed"], seq):
        rows.append((seq, GAP_CLOSED, ts_ms))
    else:
        return False, False, [(seq, DUPLICATE, ts_ms)]

    if late:
        rows.append((seq, LATE, ts_ms))
    state["max_ts"] = ts_ms if state["max_ts"] is None else max(state["max_ts"], ts_ms)
    rows.extend(_confirm(state))
    return True, late, rows
