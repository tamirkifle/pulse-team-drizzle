#!/usr/bin/env python3
"""
Pulse ingestion monitor -- data-loss / data-integrity observer.

Consumes the TCP newline-delimited JSON stream (black-box contract only:
README + DATA_DICTIONARY.md + schema.json) and reports, in real time, every
class of event that a downstream warehouse would either LOSE or STORE WRONG.

Loss taxonomy tracked:
  L1 PARSE_FAIL    malformed line -> event is unrecoverable
  L2 SEQ_GAP       per-device seq jump -> events never reached us
  L3 SILENT        device stopped emitting (dropout in progress)
  L4 OUT_OF_RANGE  valid JSON, physiologically impossible value -> poison data
  L5 SCHEMA_DRIFT  required field vanished / unknown field appeared -> NULLs
  L6 LATE_DROP     event arrived after watermark+lateness -> dropped by windowing
  L7 DUP_SEQ       same (device,seq) seen twice -> double counting
"""
import json, socket, sys, time, collections, datetime, argparse

C = dict(r="\033[31m", y="\033[33m", g="\033[32m", c="\033[36m",
         m="\033[35m", b="\033[34m", B="\033[1m", d="\033[2m", x="\033[0m")

REQUIRED = {"device_id","ts","seq","heart_rate_bpm","spo2_pct",
            "steps_cumulative","skin_temp_c","battery_pct","activity"}
RANGES = {"heart_rate_bpm":(45,175), "spo2_pct":(94,100), "skin_temp_c":(33.0,37.5),
          "battery_pct":(5,100), "steps_cumulative":(0,None)}

ALLOWED_LATENESS_S = 2.0      # typical windowed-pipeline tolerance
SILENCE_ALERT_S    = 3.0      # 3x the 1Hz interval


def parse_ts(s):
    return datetime.datetime.strptime(s, "%Y-%m-%dT%H:%M:%S.%fZ").replace(
        tzinfo=datetime.timezone.utc).timestamp()


class Monitor:
    def __init__(self):
        self.t0 = time.time()
        self.lines = 0
        self.good = 0
        self.last_seq = {}
        self.last_arrival = {}
        self.seen = collections.defaultdict(set)
        self.watermark = 0.0
        self.counts = collections.Counter()
        self.lost_events = 0          # events provably never delivered (L2)
        self.unusable = 0             # delivered but unusable (L1/L4/L5/L6)
        self.gap_detail = []
        self.range_detail = collections.Counter()
        self.drift_fields = collections.Counter()
        self.silent_open = {}
        self.per_device_lost = collections.Counter()
        self.first_seq = {}
        self.events_by_device = collections.Counter()
        self.ooo = 0
        self.max_lateness = 0.0

    def el(self):
        return time.time() - self.t0

    def log(self, code, color, msg):
        print(f"{C['d']}[{self.el():7.2f}s]{C['x']} {color}{C['B']}{code:<13}{C['x']} {msg}", flush=True)

    # ---------- per-line ingestion ----------
    def feed(self, raw):
        self.lines += 1
        try:
            ev = json.loads(raw)
            if not isinstance(ev, dict):
                raise ValueError("not an object")
        except Exception as e:
            self.counts["L1_PARSE_FAIL"] += 1
            self.unusable += 1
            snip = raw[:58].replace("\n", "")
            self.log("L1 PARSE_FAIL", C["r"], f"line#{self.lines} unparseable -> DROPPED  {C['d']}{snip!r} ({type(e).__name__}){C['x']}")
            return

        dev = ev.get("device_id", "<missing>")

        # ---- L5 schema drift ----
        missing = REQUIRED - ev.keys()
        extra = ev.keys() - REQUIRED
        if missing or extra:
            self.counts["L5_SCHEMA_DRIFT"] += 1
            self.unusable += 1
            for f in missing: self.drift_fields[f"-{f}"] += 1
            for f in extra:   self.drift_fields[f"+{f}"] += 1
            self.log("L5 DRIFT", C["m"],
                     f"{dev} seq={ev.get('seq')}  missing={sorted(missing) or '-'} "
                     f"unknown={sorted(extra) or '-'}  -> those columns land NULL")

        # ---- L4 out-of-range ----
        bad = []
        for f, (lo, hi) in RANGES.items():
            if f in ev and isinstance(ev[f], (int, float)):
                v = ev[f]
                if (lo is not None and v < lo) or (hi is not None and v > hi):
                    bad.append(f"{f}={v}")
                    self.range_detail[f] += 1
        if bad:
            self.counts["L4_OUT_OF_RANGE"] += 1
            self.unusable += 1
            self.log("L4 POISON", C["r"],
                     f"{dev} seq={ev.get('seq')}  {', '.join(bad)}  -> physiologically impossible, corrupts aggregates")

        # ---- L2 seq gap / L7 dup ----
        seq = ev.get("seq")
        if isinstance(seq, int):
            self.events_by_device[dev] += 1
            self.first_seq.setdefault(dev, seq)
            if seq in self.seen[dev]:
                self.counts["L7_DUP_SEQ"] += 1
                self.log("L7 DUPLICATE", C["y"], f"{dev} seq={seq} seen twice -> double-count risk")
            self.seen[dev].add(seq)
            prev = self.last_seq.get(dev)
            if prev is not None and seq > prev + 1:
                miss = seq - prev - 1
                self.lost_events += miss
                self.per_device_lost[dev] += miss
                self.counts["L2_SEQ_GAP"] += 1
                gap_s = time.time() - self.last_arrival.get(dev, time.time())
                self.gap_detail.append((dev, prev, seq, miss, round(gap_s, 1)))
                self.log("L2 SEQ_GAP", C["r"],
                         f"{dev} seq {prev} -> {seq}  {C['B']}{miss} events LOST{C['x']}"
                         f"  (silent {gap_s:.1f}s)")
            if prev is None or seq > prev:
                self.last_seq[dev] = seq
        self.last_arrival[dev] = time.time()

        # ---- L6 lateness / out-of-order ----
        ts = ev.get("ts")
        if isinstance(ts, str):
            try:
                et = parse_ts(ts)
            except Exception:
                self.counts["L5_SCHEMA_DRIFT"] += 1
                self.log("L5 BAD_TS", C["m"], f"{dev} ts={ts!r} fails ISO-8601 contract")
                et = None
            if et:
                if et < self.watermark:
                    lag = self.watermark - et
                    self.ooo += 1
                    self.max_lateness = max(self.max_lateness, lag)
                    if lag > ALLOWED_LATENESS_S:
                        self.counts["L6_LATE_DROP"] += 1
                        self.unusable += 1
                        self.log("L6 LATE_DROP", C["y"],
                                 f"{dev} seq={seq} event_time {lag:.1f}s behind watermark "
                                 f"(> {ALLOWED_LATENESS_S}s) -> window already closed, DROPPED")
                    else:
                        self.counts["L6_LATE_OK"] += 1
                        self.log("L6 OUT_OF_ORDER", C["c"],
                                 f"{dev} seq={seq} arrived {lag:.1f}s late (within tolerance, reordered)")
                else:
                    self.watermark = et
        if not bad and not missing and not extra:
            self.good += 1

    # ---------- silence watchdog ----------
    def watchdog(self):
        now = time.time()
        for dev, last in list(self.last_arrival.items()):
            idle = now - last
            if idle > SILENCE_ALERT_S and dev not in self.silent_open:
                self.silent_open[dev] = last
                self.counts["L3_SILENT"] += 1
                self.log("L3 SILENT", C["r"],
                         f"{dev} no data for {idle:.1f}s (expected 1 Hz) -> device dark, loss accruing")
            elif idle <= SILENCE_ALERT_S and dev in self.silent_open:
                dur = now - self.silent_open.pop(dev)
                self.log("L3 RECOVERED", C["g"], f"{dev} resumed after ~{dur:.1f}s dark")

    def heartbeat(self):
        rate = self.lines / max(self.el(), .001)
        exp = sum((self.last_seq[d] - self.first_seq[d] + 1) for d in self.last_seq) or 1
        delivered = sum(self.events_by_device.values())
        loss_pct = 100.0 * self.lost_events / exp
        print(f"{C['d']}[{self.el():7.2f}s]{C['x']} {C['b']}{C['B']}HEARTBEAT{C['x']}    "
              f"lines={self.lines} rate={rate:.1f}/s  devices={len(self.last_arrival)}  "
              f"clean={self.good}  {C['r']}lost={self.lost_events}{C['x']} "
              f"{C['y']}unusable={self.unusable}{C['x']}  loss={loss_pct:.2f}%", flush=True)

    # ---------- final ----------
    def report(self):
        exp = sum((self.last_seq[d] - self.first_seq[d] + 1) for d in self.last_seq)
        delivered = sum(self.events_by_device.values())
        W = 78
        p = print
        p()
        p(C["B"] + "=" * W + C["x"])
        p(C["B"] + "  PULSE INGESTION — DATA LOSS REPORT".ljust(W) + C["x"])
        p(C["B"] + "=" * W + C["x"])
        p(f"  observation window      : {self.el():.1f} s")
        p(f"  raw lines off the wire  : {self.lines}")
        p(f"  events the fleet claims : {exp}   (from per-device seq span)")
        p(f"  events actually received: {delivered}")
        p(f"  {C['r']}events NEVER delivered  : {self.lost_events}   "
          f"({100.0*self.lost_events/max(exp,1):.2f} % hard loss){C['x']}")
        p(f"  {C['y']}delivered but UNUSABLE  : {self.unusable}   "
          f"({100.0*self.unusable/max(delivered,1):.2f} % of delivered){C['x']}")
        usable = self.good
        p(f"  {C['g']}clean, trustworthy rows : {usable}   "
          f"({100.0*usable/max(exp,1):.2f} % of what the fleet produced){C['x']}")
        p()
        p(C["B"] + "  BREAKDOWN BY FAILURE CLASS" + C["x"])
        labels = {
            "L1_PARSE_FAIL":  ("malformed JSON lines (unrecoverable)",      C["r"]),
            "L2_SEQ_GAP":     ("sequence gaps detected (dropout evidence)", C["r"]),
            "L3_SILENT":      ("device-silence episodes",                   C["r"]),
            "L4_OUT_OF_RANGE":("poison values inside valid JSON",           C["r"]),
            "L5_SCHEMA_DRIFT":("rows with renamed/missing fields",          C["m"]),
            "L6_LATE_DROP":   ("late beyond watermark -> dropped",          C["y"]),
            "L6_LATE_OK":     ("out-of-order but recoverable",              C["c"]),
            "L7_DUP_SEQ":     ("duplicate (device,seq) pairs",              C["y"]),
        }
        for k, (lbl, col) in labels.items():
            n = self.counts.get(k, 0)
            mark = col if n else C["d"]
            p(f"    {mark}{k:<17}{C['x']} {n:>5}  {C['d']}{lbl}{C['x']}")
        p()
        if self.gap_detail:
            p(C["B"] + "  HARD-LOSS LEDGER (per gap)" + C["x"])
            for dev, a, b, n, g in self.gap_detail:
                p(f"    {dev}  seq {a} -> {b}   {C['r']}{n} rows lost{C['x']}  over ~{g}s dark")
            p()
        if self.per_device_lost:
            p(C["B"] + "  LOSS BY DEVICE" + C["x"])
            for dev, n in self.per_device_lost.most_common():
                tot = n + self.events_by_device[dev]
                p(f"    {dev}  {C['r']}{n} lost{C['x']} / {tot} expected  "
                  f"({100.0*n/max(tot,1):.1f} % of that device's data)")
            p()
        if self.range_detail:
            p(C["B"] + "  POISONED FIELDS" + C["x"])
            for f, n in self.range_detail.most_common():
                p(f"    {f:<18} {n} impossible value(s)")
            p()
        if self.drift_fields:
            p(C["B"] + "  SCHEMA DRIFT (- disappeared / + appeared)" + C["x"])
            for f, n in self.drift_fields.most_common():
                p(f"    {f:<18} {n} row(s)")
            p()
        if self.ooo:
            p(f"  worst out-of-order lateness observed: {self.max_lateness:.1f}s "
              f"({self.ooo} events arrived before their own event-time watermark)")
            p()
        p(C["B"] + "=" * W + C["x"])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="localhost")
    ap.add_argument("--port", type=int, default=9000)
    ap.add_argument("--duration", type=float, default=90)
    a = ap.parse_args()

    print(f"{C['c']}{C['B']}>>> connecting to pulse data port {a.host}:{a.port}{C['x']}", flush=True)
    s = socket.create_connection((a.host, a.port))
    s.settimeout(0.5)
    print(f"{C['g']}>>> connected. observing for {a.duration:.0f}s. "
          f"watermark lateness tolerance = {ALLOWED_LATENESS_S}s, "
          f"silence alarm = {SILENCE_ALERT_S}s{C['x']}\n", flush=True)

    m = Monitor()
    buf = b""
    last_hb = last_wd = time.time()
    try:
        while m.el() < a.duration:
            try:
                chunk = s.recv(65536)
                if not chunk:
                    m.log("L0 EOF", C["r"], "server closed the connection -> total ingestion stop")
                    break
                buf += chunk
                while b"\n" in buf:
                    line, buf = buf.split(b"\n", 1)
                    line = line.strip()
                    if line:
                        m.feed(line.decode("utf-8", "replace"))
            except socket.timeout:
                pass
            now = time.time()
            if now - last_wd >= 0.5:
                m.watchdog(); last_wd = now
            if now - last_hb >= 10:
                m.heartbeat(); last_hb = now
    except KeyboardInterrupt:
        pass
    finally:
        s.close()
        m.report()


if __name__ == "__main__":
    main()
