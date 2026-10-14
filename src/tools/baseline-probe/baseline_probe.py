#!/usr/bin/env python3
"""
Baseline probe for the Pulse emulator — Team Drizzle, Reliability/DevOps pod.

Measures what a NAIVE consumer sees on the raw TCP stream, with no platform
behind it. Produces the Section 1 / Section 9 baseline numbers.

Black-box: talks only to TCP 9000 and HTTP 9001. Never reads emulator.py.

Usage:
  python3 baseline_probe.py --duration 120
  python3 baseline_probe.py --duration 120 --disconnect-at 60 --disconnect-for 5
  python3 baseline_probe.py --duration 120 --slow-reader 50
"""
import argparse, json, socket, time, urllib.request, statistics as st
from collections import defaultdict
from datetime import datetime, timezone

DATA = ("localhost", 9000)
CTRL = "http://localhost:9001"

# Bounds taken from schema.json (the contract), not from emulator internals.
BOUNDS = {
    "heart_rate_bpm": (45, 175),
    "spo2_pct": (94, 100),
    "skin_temp_c": (33.0, 37.5),
    "battery_pct": (5, 100),
    "steps_cumulative": (0, None),
    "seq": (1, None),
}
REQUIRED = {"device_id", "ts", "seq", "heart_rate_bpm", "spo2_pct",
            "steps_cumulative", "skin_temp_c", "battery_pct", "activity"}


def ctrl(path):
    with urllib.request.urlopen(f"{CTRL}{path}", timeout=10) as r:
        return json.load(r)


def parse_ts(s):
    return datetime.strptime(s, "%Y-%m-%dT%H:%M:%S.%f%z").timestamp()


def classify(line):
    """Return (kind, obj). kind in valid|malformed|schema_drift|out_of_range|missing_fields"""
    try:
        o = json.loads(line)
    except Exception:
        return "malformed", None
    if not isinstance(o, dict):
        return "malformed", None
    # schema drift: renamed fields present, canonical ones gone
    if ("hr_bpm" in o or "spo2" in o) and not ("heart_rate_bpm" in o and "spo2_pct" in o):
        return "schema_drift", o
    missing = REQUIRED - set(o)
    if missing:
        return "missing_fields", o
    for f, (lo, hi) in BOUNDS.items():
        v = o.get(f)
        if not isinstance(v, (int, float)):
            return "out_of_range", o
        if lo is not None and v < lo:
            return "out_of_range", o
        if hi is not None and v > hi:
            return "out_of_range", o
    return "valid", o


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--duration", type=float, default=120)
    p.add_argument("--disconnect-at", type=float, default=None,
                   help="seconds into run to drop the connection")
    p.add_argument("--disconnect-for", type=float, default=5.0)
    p.add_argument("--slow-reader", type=float, default=None,
                   help="cap consumption at N events/sec to simulate a slow consumer")
    p.add_argument("--out", default="baseline_result.json")
    a = p.parse_args()

    counts = defaultdict(int)
    last_seq = {}            # device_id -> highest seq seen
    seq_gaps = defaultdict(int)   # device_id -> total missing
    gap_events = []          # (device, from_seq, to_seq, missing, at_t)
    out_of_order = 0
    lags = []                # arrival - event_ts, seconds
    first_t = last_t = None
    disconnect_window = None
    bytes_read = 0

    start = time.time()
    deadline = start + a.duration
    budget_start = start
    consumed = 0

    sock = socket.create_connection(DATA, timeout=10)
    f = sock.makefile("r", encoding="utf-8", errors="replace")
    did_disconnect = False

    while time.time() < deadline:
        # simulated consumer outage
        if (a.disconnect_at is not None and not did_disconnect
                and time.time() - start >= a.disconnect_at):
            d0 = time.time()
            try:
                f.close(); sock.close()
            except Exception:
                pass
            time.sleep(a.disconnect_for)
            sock = socket.create_connection(DATA, timeout=10)
            f = sock.makefile("r", encoding="utf-8", errors="replace")
            d1 = time.time()
            disconnect_window = (d0 - start, d1 - start, d1 - d0)
            did_disconnect = True
            # reset per-device baselines are NOT cleared: the seq jump across
            # the outage is exactly the evidence of silent loss.
            continue

        # slow-reader throttle
        if a.slow_reader:
            expected = (time.time() - budget_start) * a.slow_reader
            if consumed > expected:
                time.sleep(0.005)
                continue

        try:
            line = f.readline()
        except Exception:
            break
        if not line:
            break
        now = time.time()
        bytes_read += len(line)
        consumed += 1
        counts["received"] += 1
        if first_t is None:
            first_t = now
        last_t = now

        kind, o = classify(line.strip())
        counts[kind] += 1

        if o is None:
            continue
        dev, seq = o.get("device_id"), o.get("seq")
        ts = o.get("ts")
        if isinstance(ts, str):
            try:
                lags.append(now - parse_ts(ts))
            except Exception:
                pass
        if isinstance(dev, str) and isinstance(seq, int):
            prev = last_seq.get(dev)
            if prev is None:
                last_seq[dev] = seq
            elif seq == prev + 1:
                last_seq[dev] = seq
            elif seq > prev + 1:
                miss = seq - prev - 1
                seq_gaps[dev] += miss
                gap_events.append({"device": dev, "from_seq": prev, "to_seq": seq,
                                   "missing": miss, "at_s": round(now - start, 3)})
                last_seq[dev] = seq
            else:
                out_of_order += 1

    try:
        f.close(); sock.close()
    except Exception:
        pass

    wall = (last_t - first_t) if (first_t and last_t) else a.duration
    streamed = wall - (disconnect_window[2] if disconnect_window else 0)
    total_missing = sum(seq_gaps.values())

    status = ctrl("/status")
    rec_raw = ctrl("/control-record?limit=10000")
    record = rec_raw.get("entries", []) if isinstance(rec_raw, dict) else rec_raw

    res = {
        "profile": status.get("profile"),
        "devices_seen": len(last_seq),
        "wall_s": round(wall, 2),
        "received": counts["received"],
        "throughput_ev_s": round(counts["received"] / streamed, 1) if streamed > 0 else None,
        "emulator_events_emitted": status.get("events_emitted"),
        "classification": {
            "valid": counts["valid"],
            "malformed": counts["malformed"],
            "schema_drift": counts["schema_drift"],
            "out_of_range": counts["out_of_range"],
            "missing_fields": counts["missing_fields"],
        },
        "pct_not_trustworthy": round(
            100.0 * (counts["received"] - counts["valid"]) / counts["received"], 2
        ) if counts["received"] else None,
        "pct_schema_drift": round(100.0 * counts["schema_drift"] / counts["received"], 2) if counts["received"] else None,
        "seq_gap_total_missing": total_missing,
        "seq_gap_devices": len(seq_gaps),
        "out_of_order_events": out_of_order,
        "lag_s": {
            "p50": round(st.quantiles(lags, n=100)[49], 3) if len(lags) > 2 else None,
            "p95": round(st.quantiles(lags, n=100)[94], 3) if len(lags) > 2 else None,
            "max": round(max(lags), 3) if lags else None,
        },
        "disconnect": ({"at_s": round(disconnect_window[0], 2),
                        "duration_s": round(disconnect_window[2], 2),
                        "events_lost_by_seq_gap": total_missing}
                       if disconnect_window else None),
        "control_record_entries": len(record),
        "control_record_anomalies": [e for e in record if e.get("kind") == "anomaly"],
        "gap_sample": gap_events[:5],
    }
    print(json.dumps(res, indent=2))
    with open(a.out, "w") as fh:
        json.dump({"result": res, "gaps": gap_events, "control_record": record}, fh, indent=2)
    return res


if __name__ == "__main__":
    main()
