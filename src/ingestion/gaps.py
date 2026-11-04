"""
What a reconnect missed: the ingest-ledger `gap` record (ING-03).

Contract: docs/contracts/ingest-ledger.md. Reconciliation makes every seq inside a
gap's `missing` ranges outcome O5, so a range that is too short leaves seqs
unexplained (M1 fails). Too long is harmless for a seq that was stored anyway.

How the emulator sends decides the rule (docs/emulator-behaviour.md):

  * Events made while we are not a client are never sent to us.
  * Everything made after the emulator registered our new connection reaches
    us: fresh lines at once, late-held lines 4-8 s later with their old ts.
  * So per device, the first seq we can trust after a reconnect is the lowest
    seq whose ts is at or after the registration. That moment is read off the
    emulator's own clock, from the lines of the connection's first
    FRESH_PROBE_S: the oldest ts within `band_s` of the newest. Fresh lines
    all carry a ts at or after the registration and span about the time from
    connect to the end of the probe (the band); a late release is at least
    4 s older than the fresh line next to it (docs/emulator-behaviour.md), so it
    never sets the cut while the band stays under that.

Pure: no Kafka, no sockets. The connector feeds it lines on the socket thread
(one append per line, only during the window) and writes what finalize() returns.
"""
from datetime import datetime, timezone

FRESH_PROBE_S = 0.5
BAND_MARGIN_S = 0.5     # on top of connect-to-probe-end; well under the 4-8 s of a late hold


def _secs(ts):
    """Unix time of a ts, or None if it is not a date (TS_RE checks widths only)."""
    try:
        return datetime.fromisoformat(ts[:-1].decode()).replace(tzinfo=timezone.utc).timestamp()
    except ValueError:
        return None


class GapWindow:
    """One reconnect. `before` is {device: (run, highest in-order seq)} from the
    run tracker when the connection was lost (or from the raw-events tail after
    a connector restart)."""

    def __init__(self, before, outage, first_line_at, restarted=False, connected_at=None):
        self.before = dict(before)
        self.outage = dict(outage)      # disconnected_at, evicted_at, reconnected_at, outage_s
        self.first_line_at = first_line_at
        self.restarted = restarted      # the emulator restarted: no old-run tail exists
        # fresh lines in the probe span at most connect -> probe end, plus scheduling
        waited = first_line_at - connected_at if connected_at is not None else 0.0
        self.band_s = max(0.0, waited) + FRESH_PROBE_S + BAND_MARGIN_S
        self.fresh_from = None          # emulator ts (bytes), set after FRESH_PROBE_S
        self._probe = []                # ts of the lines in the first FRESH_PROBE_S
        self._seen = {}                 # (device, run) -> [(seq, ts), ...]

    def observe(self, device, run, seq, ts, now):
        if device is None or seq is None or ts is None or _secs(ts) is None:
            return
        if self.fresh_from is None:
            if now - self.first_line_at <= FRESH_PROBE_S:
                self._probe.append(ts)
            else:
                self.fresh_from = self._cut() or ts
        self._seen.setdefault((device, run), []).append((seq, ts))

    def _cut(self):
        """The registration moment, from above: the oldest probe ts within
        band_s of the newest. None before any line."""
        if not self._probe:
            return None
        newest = _secs(max(self._probe))
        return min(t for t in self._probe if _secs(t) >= newest - self.band_s)

    def _first_fresh(self, seen):
        """The lowest seq made after the registration, or None."""
        cut = self.fresh_from if self.fresh_from is not None else self._cut()
        fresh = [s for s, t in seen if cut is None or t >= cut]
        return min(fresh) if fresh else None

    def finalize(self, default_run):
        """One gap record body per run that has something to report, as
        {run_id: fields}; at least one (for default_run), so every reconnect
        has its gap record even when nothing was missed. The caller adds event,
        source_id, logged_at."""
        per_run = {}

        def rec(run):
            return per_run.setdefault(run, {"missing": {}, "not_seen_after": {},
                                            "devices_seq_restarted": 0,
                                            "devices_not_seen_again": 0})

        by_device = {}
        for (device, run), seen in self._seen.items():
            by_device.setdefault(device, {})[run] = seen

        for device, (old_run, last) in self.before.items():
            runs = by_device.get(device, {})
            if not runs:
                if self.restarted:      # gone with the old emulator: nothing of it is missing
                    continue
                r = rec(old_run)
                r["devices_not_seen_again"] += 1
                r["not_seen_after"][device] = last
                continue
            # The old run first: fresh old-run lines bound its range; only late
            # ones (an old-run straggler after a run change) bound nothing.
            old_first = self._first_fresh(runs[old_run]) if old_run in runs else None
            if old_first is not None and old_first > last + 1:
                rec(old_run)["missing"][device] = [last + 1, old_first - 1]
            others = [r for r in runs if r != old_run]
            if not others:
                if old_first is None:   # only late lines so far: nothing to bound it
                    rec(old_run)["not_seen_after"][device] = last
                continue
            # The device is also on another run: its seq restarted. Checked even
            # when old-run lines came too, or a straggler would hide the new range.
            new_run = max(others, key=lambda r: max(t for _, t in runs[r]))
            first = self._first_fresh(runs[new_run])
            r = rec(new_run)
            r["devices_seq_restarted"] += 1
            if first is not None and first > 1:
                r["missing"][device] = [1, first - 1]
            if old_first is None and not self.restarted:
                rec(old_run)["not_seen_after"][device] = last   # its old-run tail is unknown

        report = {run: r for run, r in per_run.items()
                  if r["missing"] or r["not_seen_after"] or r["devices_seq_restarted"]}
        if not report:
            report = {default_run: rec(default_run)}
        out = {}
        for run, r in report.items():
            body = dict(self.outage)
            body.update(devices_with_gap=len(r["missing"]),
                        missing_events=sum(b - a + 1 for a, b in r["missing"].values()),
                        devices_seq_restarted=r["devices_seq_restarted"],
                        devices_not_seen_again=r["devices_not_seen_again"],
                        missing=r["missing"], not_seen_after=r["not_seen_after"])
            out[run] = body
        return out
