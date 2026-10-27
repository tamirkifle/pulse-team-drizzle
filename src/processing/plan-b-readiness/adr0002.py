"""ADR-0002 late and gap rules for one key, with no engine code.

The Spark and the PyFlink job both call these functions, so the two engines run the
same rule and only the state, timer and ordering plumbing differs.

The key is (source_id, run_id, device_id). Per key:

- **Late.** The watermark is max `ts` seen - 10 s. An event with `ts` below it gets
  `is_late` and is kept (ADR-0002).
- **Gaps.** A jump in `seq` opens a pending gap. Emulator late events keep their
  original `seq` (docs/emulator-behaviour.md), so a gap may still fill. A gap is
  confirmed, and reported, once the watermark passes the event that revealed it:
  from then on any missing event would be flagged late anyway. A missing seq that
  arrives after its gap was reported is reported as a `gap_fill`.
- **Duplicates.** A seq at or below the highest seen that no gap is waiting for is a
  duplicate. It is flagged and kept: dedup is out of scope here.

State is a plain dict, so each engine can store it as JSON or pickled bytes.
"""
from datetime import datetime, timezone

LATENESS_MS = 10_000


def ts_ms(ts):
    """`ts` string from valid-events (UTC, `Z`) to epoch ms."""
    return int(datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp() * 1000)


def ms_ts(ms):
    """Epoch ms back to a valid-events `ts` string (UTC, millisecond precision, `Z`)."""
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def new_state():
    """Empty state for a key that has not sent anything yet.

    max_ts:    highest event time seen (ms), the base of the watermark
    high_seq:  highest seq seen
    pending:   [lo, hi, deadline_ms]  gaps that may still fill
    confirmed: [lo, hi]               gaps already reported, kept to tell a late fill from a duplicate
    """
    return {"max_ts": None, "high_seq": None, "pending": [], "confirmed": []}


def _take(ranges, seq):
    """Remove seq from a list of [lo, hi, ...] ranges. True if it was in one.

    A range that loses a seq from its middle is split in two; any extra fields (the
    deadline of a pending gap) are copied to both halves.
    """
    for i, r in enumerate(ranges):
        lo, hi = r[0], r[1]
        if lo <= seq <= hi:
            rest = r[2:]
            parts = [[a, b] + rest for a, b in ((lo, seq - 1), (seq + 1, hi)) if a <= b]
            ranges[i:i + 1] = parts
            return True
    return False


def _gap(key, lo, hi, **extra):
    """Output record for a reported gap: seqs lo..hi of this key are missing."""
    source_id, run_id, device_id = key
    return dict(kind="gap", source_id=source_id, run_id=run_id, device_id=device_id,
                first_missing_seq=lo, last_missing_seq=hi, **extra)


def advance(state, key, watermark_ms):
    """Confirm every pending gap whose revealing event the watermark has passed.

    Called after each event with the key's own watermark, and by an engine timer with
    the engine's watermark. Moves those gaps from pending to confirmed and returns a
    `gap` record for each.
    """
    out, keep = [], []
    for lo, hi, deadline in state["pending"]:
        if watermark_ms >= deadline:
            state["confirmed"].append([lo, hi])
            out.append(_gap(key, lo, hi, confirmed_at_watermark=ms_ts(watermark_ms)))
        else:
            keep.append([lo, hi, deadline])
    state["pending"] = keep
    return out


def on_event(state, key, event):
    """Apply one event, in arrival order. Returns the records to emit.

    Always one `event` record (with is_late and is_duplicate), plus a `gap_fill` if the
    event fills a gap already reported, plus a `gap` for each gap this event confirms.
    The watermark used for is_late is the one before this event moves max_ts.
    """
    t, seq = ts_ms(event["ts"]), event["seq"]
    source_id, run_id, device_id = key
    out = []

    watermark = None if state["max_ts"] is None else state["max_ts"] - LATENESS_MS
    is_late = watermark is not None and t < watermark
    is_duplicate = False
    if state["high_seq"] is None:
        # First event of the key. Seqs before it (warm-up, a late connect) are
        # reconciliation's job (O5/O6), not a live gap.
        state["high_seq"] = seq
    elif seq > state["high_seq"] + 1:
        state["pending"].append([state["high_seq"] + 1, seq - 1, t])
        state["high_seq"] = seq
    elif seq == state["high_seq"] + 1:
        state["high_seq"] = seq
    elif _take(state["pending"], seq):
        pass  # filled before its gap was reported
    elif _take(state["confirmed"], seq):
        out.append(dict(kind="gap_fill", source_id=source_id, run_id=run_id,
                        device_id=device_id, seq=seq, ts=event["ts"]))
    else:
        is_duplicate = True

    out.append(dict(kind="event", source_id=source_id, run_id=run_id, device_id=device_id,
                    seq=seq, ts=event["ts"], line_no=event.get("line_no"),
                    is_late=is_late, is_duplicate=is_duplicate,
                    watermark=None if watermark is None else ms_ts(watermark)))

    state["max_ts"] = t if state["max_ts"] is None else max(state["max_ts"], t)
    out.extend(advance(state, key, state["max_ts"] - LATENESS_MS))
    return out


def next_deadline(state):
    """Earliest pending deadline (event-time ms), for an engine timer. None if none."""
    return min((d for _, _, d in state["pending"]), default=None)
