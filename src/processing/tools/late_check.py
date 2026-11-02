"""PRC-03-late: inject late events and check that the job flags them (docs/benchmarks.md).

Needs the stack up with the thin-slice job running. Uses only the emulator's documented
HTTP API and the database, through `docker exec` on the TimescaleDB container.

    python late_check.py --run-id r-1 --delay-s 15     # expect all 10 flagged
    python late_check.py --run-id r-2 --delay-s 5 --expect on-time

For each held-back event (from the control record) it reports how far behind it
arrived: the device's newest `ts` among events ingested before it, minus its own `ts`.
That is the number `is_late` compares with the 10 s bound. It passes when every event
is stored, and is late (more than 10 s behind, `is_late`, a `late` row) or on time
(none of those), as --expect says.
"""
import argparse
import json
import subprocess
import sys
import time
import urllib.request

LATENESS_S = 10


def http(url, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.loads(r.read())


def held_events(emulator, anomaly_id, count, timeout_s):
    """The (device_id, seq, ts) of each event the inject held back, from the control record.

    The inject's own entry comes first; one entry per held event follows it.
    """
    after = int(anomaly_id.split("-")[1])
    deadline = time.monotonic() + timeout_s
    while True:
        entries = http(f"{emulator}/control-record?limit=2000")
        entries = entries.get("entries", entries) if isinstance(entries, dict) else entries
        held = [e["details"] for e in entries
                if e.get("kind") == "anomaly" and e.get("scenario") == "late"
                and int(e["anomaly_id"].split("-")[1]) > after and "seq" in e.get("details", {})]
        if len(held) >= count:
            return [(d["device_id"], int(d["seq"]), d["ts"]) for d in held[:count]]
        if time.monotonic() > deadline:
            sys.exit(f"only {len(held)} of {count} held events in the control record")
        time.sleep(1)


def psql(container, sql):
    out = subprocess.run(["docker", "exec", "-i", container, "psql", "-U", "pulse", "-d", "pulse",
                          "-tA", "-F", "|", "-c", sql], capture_output=True, text=True, check=True)
    return [line.split("|") for line in out.stdout.splitlines() if line]


def check(container, run_id, held):
    """One row per held event: found, is_late, seconds behind, has a late row."""
    values = ",".join(f"('{d}', {s})" for d, s, _ in held)
    sql = f"""
    SELECT h.device_id, h.seq, t.ts IS NOT NULL, t.is_late,
           extract(epoch FROM (SELECT max(p.ts) FROM telemetry p
                               WHERE p.source_id = t.source_id AND p.run_id = t.run_id
                                 AND p.device_id = t.device_id AND p.ingested_at < t.ingested_at) - t.ts),
           EXISTS (SELECT 1 FROM quality_events q
                   WHERE q.run_id = h.run_id AND q.device_id = h.device_id
                     AND q.seq = h.seq AND q.kind = 'late')
    FROM (SELECT '{run_id}' AS run_id, v.* FROM (VALUES {values}) AS v(device_id, seq)) h
    LEFT JOIN telemetry t ON t.run_id = h.run_id AND t.device_id = h.device_id AND t.seq = h.seq
    ORDER BY h.device_id, h.seq"""
    return [(r[0], int(r[1]), r[2] == "t", r[3] == "t", float(r[4]) if r[4] else None, r[5] == "t")
            for r in psql(container, sql)]


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--run-id", required=True, help="the run_id the connector stamps on this run")
    ap.add_argument("--delay-s", type=float, default=15)
    ap.add_argument("--count", type=int, default=10)
    ap.add_argument("--expect", choices=["late", "on-time"], default="late")
    ap.add_argument("--emulator", default="http://localhost:9001")
    ap.add_argument("--db-container", default="pulse-timescaledb")
    args = ap.parse_args()

    reply = http(f"{args.emulator}/inject",
                 {"scenario": "late", "params": {"count": args.count, "delay_s": args.delay_s}})
    print(f"inject {reply['anomaly_id']}: late, count {args.count}, delay_s {args.delay_s}")
    held = held_events(args.emulator, reply["anomaly_id"], args.count, timeout_s=60)

    # Wait until the emulator has released them all, then for the sinks (200 ms) and slack.
    deadline = time.monotonic() + args.delay_s + 60
    while http(f"{args.emulator}/status").get("late_buffered", 0) and time.monotonic() < deadline:
        time.sleep(1)
    time.sleep(10)

    rows = check(args.db_container, args.run_id, held)
    print("device_id      seq     stored  is_late  behind_s  late_row")
    for device, seq, stored, late, behind, late_row in rows:
        b = "-" if behind is None else f"{behind:.3f}"
        print(f"{device:14} {seq:<7} {stored!s:7} {late!s:8} {b:>8}  {late_row}")

    behinds = [r[4] for r in rows if r[4] is not None]
    want = args.expect == "late"
    ok = len(rows) == args.count and all(
        stored and late == want and late_row == want
        and behind is not None and (behind > LATENESS_S) == want
        for _, _, stored, late, behind, late_row in rows)
    span = f"{min(behinds):.3f}–{max(behinds):.3f} s" if behinds else "n/a"
    print(f"{sum(r[2] for r in rows)}/{args.count} stored, {sum(r[3] for r in rows)} is_late, "
          f"{sum(r[5] for r in rows)} late rows, behind {span}: {'PASS' if ok else 'FAIL'}")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
