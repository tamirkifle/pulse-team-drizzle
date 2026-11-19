#!/usr/bin/env python3
"""PRC-05 reconciliation: every expected seq of a run gets one outcome (ADR-0002).

    python reconcile.py                      # service: a pass every 60 s on the current run
    python reconcile.py --run <id> --final   # one final pass over every seq of a run, then exit

Each pass (L-recon-live, docs/contracts/database.md "reconciliation"):
  1. reads GET /control-record and upserts the run's entries into `control_record`;
  2. loads the run's evidence: telemetry, dlq_events, the ledger's gap records, the
     control record, and the (device, seq) pairs seen in raw-events;
  3. classifies with outcomes.py, over the seqs that reached raw-events more than the
     30 s settle horizon ago during a run (so F2 shows as pipeline_loss), or every seq
     in a final pass, for every device of the run's profile;
  4. writes the changed `reconciliation` rows and each anomaly's `coverage`;
  5. sets pulse_reconciliation_unexplained and ..._last_pass_timestamp_seconds.

The current run is the newest `run_started` of SOURCE_ID in the ingest ledger. A run
ends at the next run's `run_started` (a profile change closes the run cleanly; /stop
drops what the emulator still holds). The final pass runs SETTLE_S after that, so late
events and pipeline delay are in; on a run with no next run it exits 2 (#19). A final
pass that finishes upserts the run's `reconciliation_final` row, so the health view can
tell a final count from the last live pass (#98); an exit 2 writes none.

raw-events is read from the beginning (24 h retention) by a background consumer that
keeps only (device, seq) per run, and per device the seq it had reached each second.
A final pass waits until it has caught up.
"""
import argparse, json, os, re, sys, threading, time, urllib.request
from itertools import islice
from datetime import datetime

import psycopg
from psycopg.types.json import Jsonb
from confluent_kafka import OFFSET_BEGINNING, Consumer, TopicPartition
from prometheus_client import Gauge, start_http_server

from outcomes import Horizon, RunEvidence, classify, coverage, devices_of, unexplained

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
RAW_TOPIC = os.getenv("RAW_TOPIC", "raw-events")
EMULATOR = os.getenv("EMULATOR_CONTROL_URL", "http://localhost:9001")
SOURCE_ID = os.getenv("SOURCE_ID", "emu-1")
PASS_S = float(os.getenv("PASS_S", "60"))
SETTLE_S = float(os.getenv("SETTLE_S", "30"))   # covers the 10 s lateness bound + 5 s budget
METRICS_PORT = int(os.getenv("METRICS_PORT", "8000"))

UNEXPLAINED = Gauge("pulse_reconciliation_unexplained",
                    "Expected seqs of the current run that are pipeline_loss or unexplained")
LAST_PASS = Gauge("pulse_reconciliation_last_pass_timestamp_seconds",
                  "Unix time of the last completed reconciliation pass")

SEQ = re.compile(rb'"seq":\s*(\d+)\s*[,}]')   # an integer followed by , or } (raw-events "Runs")


def ms(iso):
    """Epoch ms from the contracts' ISO-8601 text, or None."""
    if not iso:
        return None
    return int(datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp() * 1000)


class RawSeen:
    """Background raw-events reader: the (device, seq) pairs of each run, from the topic's start.

    One bitmap per (run, device), a bit per seq, so 24 h of soak-200 stays a few MB.
    """

    def __init__(self):
        self.bits, self.lock = {}, threading.Lock()   # (run_id, device) -> bytearray
        self.horizons = {}                            # run_id -> Horizon
        self.caught_up = threading.Event()
        threading.Thread(target=self._run, daemon=True).start()

    def _add(self, run_id, device, seq):
        b = self.bits.setdefault((run_id, device), bytearray())
        if seq // 8 >= len(b):
            b.extend(bytes(seq // 8 + 1 - len(b)))
        b[seq // 8] |= 1 << (seq % 8)

    def get(self, run_id):
        """The run's (device, seq) pairs, as a RawView (a copy of its bitmaps)."""
        with self.lock:
            return RawView({d: bytes(b) for (r, d), b in self.bits.items() if r == run_id})

    def upto(self, run_id, cutoff_ms):
        """{device: highest seq of the run that reached raw-events before cutoff_ms}."""
        with self.lock:
            h = self.horizons.get(run_id)
            return h.upto(cutoff_ms) if h else {}

    def _run(self):
        c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "pulse-reconciliation",
                      "enable.auto.commit": False,
                      "queued.max.messages.kbytes": 8192})   # prefetch 8 MB, not the 64 MB default
        parts = c.list_topics(RAW_TOPIC, timeout=30).topics[RAW_TOPIC].partitions
        tps = [TopicPartition(RAW_TOPIC, p, OFFSET_BEGINNING) for p in parts]
        marks = {p: c.get_watermark_offsets(TopicPartition(RAW_TOPIC, p), timeout=30) for p in parts}
        ends = {p: high for p, (low, high) in marks.items() if high > low}   # empty: already caught up
        c.assign(tps)
        while True:
            for m in c.consume(1000, timeout=1.0):
                if m.error():
                    continue
                if m.offset() + 1 >= ends.get(m.partition(), 0):
                    ends.pop(m.partition(), None)
                headers = {k: (v or b"").decode() for k, v in (m.headers() or [])}
                found = SEQ.search(m.value() or b"")
                if found and m.key() and headers.get("source_id") == SOURCE_ID:
                    run_id, device, seq = (headers.get("run_id"), m.key().decode(errors="replace"),
                                           int(found.group(1)))
                    kind, at = m.timestamp()   # the connector's produce time
                    with self.lock:
                        self._add(run_id, device, seq)
                        self.horizons.setdefault(run_id, Horizon(SETTLE_S * 1000)).add(
                            device, seq, at if kind else int(time.time() * 1000))
            if not ends:
                self.caught_up.set()


class RawView:
    """A run's raw-events pairs: `(device, seq) in view` and iteration, without a set."""

    def __init__(self, bits):
        self.bits = bits

    def __contains__(self, pair):
        b = self.bits.get(pair[0])
        return b is not None and pair[1] // 8 < len(b) and bool(b[pair[1] // 8] >> (pair[1] % 8) & 1)

    def __iter__(self):
        for d, b in self.bits.items():
            for i, byte in enumerate(b):
                for j in range(8):
                    if byte >> j & 1:
                        yield d, i * 8 + j


def control_record():
    """All entries of GET /control-record."""
    with urllib.request.urlopen(f"{EMULATOR}/control-record?limit=1000000", timeout=30) as r:
        return json.load(r)["entries"]


def runs(db):
    """[(run_id, start_ms)] of SOURCE_ID, oldest first, from the run_started records."""
    rows = db.execute(
        "SELECT run_id, logged_at, payload->>'first_ts' FROM ingest_ledger "
        "WHERE source_id = %s AND event = 'run_started' ORDER BY logged_at", (SOURCE_ID,)).fetchall()
    return [(r, min(int(at.timestamp() * 1000), ms(first) or 1 << 62)) for r, at, first in rows]


def entries_of(run_id, entries, all_runs):
    """The control-record entries whose own ts falls in the run's span."""
    spans = dict((r, (start, nxt)) for (r, start), (_, nxt)
                 in zip(all_runs, all_runs[1:] + [(None, 1 << 62)]))
    start, end = spans.get(run_id, (0, 1 << 62))
    return [e for e in entries if start <= ms(e["ts"]) < end]


def evidence(db, run_id, raw, entries, final, devices):
    """A RunEvidence for one run, from the database, raw-events and the control record."""
    ev = RunEvidence(raw=raw.get(run_id), devices=devices)
    # Streamed from a server-side cursor, and the repeated strings interned: a 30-min
    # soak-200 run is about 300k rows, which would not fit the 256 MB limit as copies.
    with db.cursor(name="stored", withhold=True) as cur:
        cur.itersize = 10_000
        cur.execute(
            "SELECT DISTINCT ON (device_id, seq) device_id, seq, is_late, origin FROM telemetry "
            "WHERE source_id = %s AND run_id = %s ORDER BY device_id, seq, stored_at",
            (SOURCE_ID, run_id))
        for d, s, late, origin in cur:
            ev.stored[(sys.intern(d), s)] = (late, sys.intern(origin))
    for dlq_id, d, s in db.execute(
            "SELECT dlq_id, device_id, seq FROM dlq_events WHERE source_id = %s AND run_id = %s "
            "AND replay_of IS NULL ORDER BY dlq_at", (SOURCE_ID, run_id)):
        if s is not None:
            ev.dlq.setdefault((d, s), dlq_id)
        elif d is not None:
            ev.dlq_no_seq.setdefault(d, []).append(dlq_id)
    for at, p in db.execute(
            "SELECT logged_at, payload FROM ingest_ledger WHERE source_id = %s AND run_id = %s "
            "AND event = 'gap' ORDER BY logged_at", (SOURCE_ID, run_id)):
        down = ms(p.get("evicted_at")) or ms(p.get("disconnected_at")) or 0
        gap_id = f"gap@{at.isoformat()}"
        ev.gaps.append((gap_id, p.get("missing") or {}, down,
                        ms(p.get("reconnected_at")) or 1 << 62))
        for d, last in (p.get("not_seen_after") or {}).items():
            ev.unbounded.append((gap_id, d, last))
    open_dropouts = {}
    for e in entries:
        det = e.get("details") or {}
        dev, a = det.get("device_id"), e["anomaly_id"]
        if e["scenario"] == "corrupt" and "seq_replaced" in det:
            ev.corrupt.append((a, dev, det["seq_replaced"], det.get("mode")))
        elif e["scenario"] == "dropout" and "first_missing_seq" in det:
            open_dropouts.setdefault(dev, []).append(len(ev.dropouts))
            ev.dropouts.append((a, dev, det["first_missing_seq"], None))
        elif e["scenario"] == "dropout" and "last_missing_seq" in det and open_dropouts.get(dev):
            i = open_dropouts[dev].pop(0)
            a0, _, first, _ = ev.dropouts[i]
            ev.dropouts[i] = (a0, dev, first, det["last_missing_seq"])
        elif e["scenario"] == "late" and "seq" in det:
            held = ms(det.get("ts") or e["ts"])
            ev.held.append((a, dev, det["seq"], held, held + int(float(det.get("delay_s", 0)) * 1000)))
        elif det.get("event") == "reset_to_normal":
            ev.resets.append(ms(e["ts"]))
    if not final:   # a final pass starts SETTLE_S after the run ended (main)
        # From raw-events, not telemetry: while storing stops (F2) the horizon keeps
        # moving, so what reached Kafka but was not stored counts (dashboards.md).
        ev.upto = raw.upto(run_id, int((time.time() - SETTLE_S) * 1000))
    return ev


def write(db, run_id, entries, outcomes, covered, last):
    """Upsert the changed reconciliation rows and the run's control_record entries."""
    changed = ((SOURCE_ID, run_id, d, s, o, ev) for (d, s), (o, ev) in outcomes.items()
               if last.get((d, s)) != (o, ev))
    n = 0
    with db.transaction():
        with db.cursor() as cur:
            while chunk := list(islice(changed, 10_000)):   # in chunks, not one 300k-row list
                cur.executemany(
                    "INSERT INTO reconciliation (source_id, run_id, device_id, seq, outcome, evidence) "
                    "VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (source_id, run_id, device_id, seq) "
                    "DO UPDATE SET outcome = EXCLUDED.outcome, evidence = EXCLUDED.evidence", chunk)
                last.update({(d, s): (o, ev) for _, _, d, s, o, ev in chunk})
                n += len(chunk)
            cur.executemany(
                "INSERT INTO control_record (source_id, run_id, recorded_at, record_kind, scenario, "
                "anomaly_id, details, coverage) VALUES (%s, %s, %s, %s, %s, %s, %s, %s) "
                "ON CONFLICT (source_id, run_id, recorded_at, anomaly_id) "
                "DO UPDATE SET coverage = EXCLUDED.coverage",
                [(SOURCE_ID, run_id, e["ts"], e["kind"], e.get("scenario"), e["anomaly_id"],
                  Jsonb(e.get("details") or {}), covered.get(e["anomaly_id"])) for e in entries])
    return n


def one_pass(db, raw, run_id, final, last):
    """Reconcile one run; returns (expected seqs, unexplained, rows written)."""
    entries = control_record()
    all_runs = runs(db)
    mine = entries_of(run_id, entries, all_runs)
    start_ms = dict(all_runs).get(run_id, 0)
    # The profile entry comes just before the run's start, so it is not in `mine`. In
    # the run's first SETTLE_S no device is due yet.
    settled = final or start_ms < (time.time() - SETTLE_S) * 1000
    devices = devices_of(entries, start_ms) if settled else None
    ev = evidence(db, run_id, raw, mine, final, devices)
    outcomes = classify(ev)
    n = unexplained(outcomes)
    written = write(db, run_id, mine, outcomes, coverage(ev, outcomes), last)
    UNEXPLAINED.set(n)
    LAST_PASS.set(time.time())
    return len(outcomes), n, written


def write_final(db, run_id, expected, unaccounted):
    """Upsert the run's reconciliation_final row (database.md); a re-run replaces it."""
    db.execute(
        "INSERT INTO reconciliation_final (source_id, run_id, finalized_at, expected, unaccounted) "
        "VALUES (%s, %s, clock_timestamp(), %s, %s) ON CONFLICT (source_id, run_id) "
        "DO UPDATE SET finalized_at = EXCLUDED.finalized_at, expected = EXCLUDED.expected, "
        "unaccounted = EXCLUDED.unaccounted", (SOURCE_ID, run_id, expected, unaccounted))


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--run", help="the run to reconcile (default: the current run)")
    ap.add_argument("--final", action="store_true", help="every seq, once, then exit")
    args = ap.parse_args()

    with psycopg.connect(autocommit=True) as db:   # PGHOST, PGUSER, ... from the environment
        if args.final:
            all_runs = runs(db)
            run_id = args.run or all_runs[-1][0]
            ids = [r for r, _ in all_runs]
            if run_id not in ids or ids.index(run_id) == len(ids) - 1:
                print(f"{run_id}: no next run_started, so the run has not ended. Start the next "
                      "run first (make run-start PROFILE=normal-10), then run this again.")
                return 2
            ended_ms = all_runs[ids.index(run_id) + 1][1]
            time.sleep(max(0, ended_ms / 1000 + SETTLE_S - time.time()))
            raw = RawSeen()   # after the wait: it catches up to the topic's end as of now
            raw.caught_up.wait()
            total, n, _ = one_pass(db, raw, run_id, True, {})
            write_final(db, run_id, total, n)
            print(f"{run_id}: {total} expected seqs, {n} unexplained (pipeline_loss + unexplained)")
            for o, c in db.execute("SELECT outcome, count(*) FROM reconciliation WHERE run_id = %s "
                                   "GROUP BY outcome ORDER BY outcome", (run_id,)):
                print(f"  {o:24} {c}")
            return 0 if n == 0 else 1

        raw = RawSeen()
        start_http_server(METRICS_PORT)
        last, last_run = {}, None
        while True:
            all_runs = runs(db)
            run_id = args.run or (all_runs[-1][0] if all_runs else None)
            if run_id and raw.caught_up.is_set():
                if run_id != last_run:
                    last, last_run = {}, run_id
                try:
                    total, n, written = one_pass(db, raw, run_id, False, last)
                    print(f"pass {run_id}: {total} seqs checked, {n} unexplained, {written} rows written",
                          flush=True)
                except Exception as e:   # one bad pass must not stop the service
                    last.clear()         # its writes rolled back: the next pass writes every row
                    print(f"pass {run_id} failed: {e!r}", flush=True)
            time.sleep(PASS_S)


if __name__ == "__main__":
    raise SystemExit(main())
