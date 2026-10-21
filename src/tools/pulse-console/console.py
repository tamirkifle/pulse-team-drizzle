#!/usr/bin/env python3
"""
Pulse Console - a local web UI for the Pulse emulator.

    python3 console.py            then open http://localhost:8080

What it does:
  * serves the console page
  * proxies the emulator's control API (9001) so the browser can drive it
  * consumes the telemetry stream (9000) and runs the loss detector live
  * pushes events, detections, device health and stats to the page over SSE

stdlib only, same as the emulator. It never reads emulator.py - it speaks
only the documented TCP + HTTP interface.
"""
import json, socket, threading, time, queue, datetime, collections, argparse, os, sys, urllib.request, urllib.error
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))

REQUIRED = {"device_id","ts","seq","heart_rate_bpm","spo2_pct",
            "steps_cumulative","skin_temp_c","battery_pct","activity"}
RANGES = {"heart_rate_bpm":(45,175), "spo2_pct":(94,100), "skin_temp_c":(33.0,37.5),
          "battery_pct":(5,100), "steps_cumulative":(0,None)}
ALLOWED_LATENESS_S = 2.0
SILENCE_ALERT_S    = 3.0

CLASSES = {
  "L1":("PARSE_FAIL","malformed line, event unrecoverable","bad"),
  "L2":("SEQ_GAP","events never reached us","bad"),
  "L3":("SILENT","device stopped emitting","bad"),
  "L4":("POISON","impossible value inside valid JSON","bad"),
  "L5":("SCHEMA_DRIFT","required field renamed or missing","drift"),
  "L6":("LATE_DROP","arrived past the watermark","warn"),
  "L7":("DUP_SEQ","same (device,seq) twice","warn"),
}


def parse_ts(s):
    return datetime.datetime.strptime(s, "%Y-%m-%dT%H:%M:%S.%fZ").replace(
        tzinfo=datetime.timezone.utc).timestamp()


class Hub:
    """Fan-out to every connected browser."""
    def __init__(self):
        self.clients = []
        self.lock = threading.Lock()

    def add(self):
        q = queue.Queue(maxsize=600)
        with self.lock:
            self.clients.append(q)
        return q

    def drop(self, q):
        with self.lock:
            if q in self.clients:
                self.clients.remove(q)

    def send(self, kind, payload):
        msg = json.dumps({"kind": kind, "data": payload})
        with self.lock:
            targets = list(self.clients)
        for q in targets:
            try:
                q.put_nowait(msg)
            except queue.Full:
                pass


class Detector:
    def __init__(self, hub):
        self.hub = hub
        self.lock = threading.Lock()
        self.reset()

    def reset(self):
        # clearing counters must not touch the socket state: the reader owns that
        prev_connected = getattr(self, "connected", False)
        self.t0 = time.time()
        self.lines = 0
        self.good = 0
        self.lost = 0
        self.unusable = 0
        self.last_seq = {}
        self.last_arrival = {}
        self.first_seq = {}
        self.seen = collections.defaultdict(set)
        self.events_by_device = collections.Counter()
        self.per_device_lost = collections.Counter()
        self.counts = collections.Counter()
        self.range_detail = collections.Counter()
        self.drift_fields = collections.Counter()
        self.drift_devices = set()
        self.watermark = 0.0
        self.silent_open = {}
        self.recent = collections.deque(maxlen=25)
        self.issues = collections.deque(maxlen=400)
        self.connected = prev_connected

    def _issue(self, cls, device, text, detail=None):
        a, b, sev = CLASSES[cls]
        rec = {"t": round(time.time() - self.t0, 2), "cls": cls, "name": a,
               "sev": sev, "device": device, "text": text, "detail": detail or ""}
        self.issues.append(rec)
        self.hub.send("issue", rec)

    def expected(self):
        return sum((self.last_seq[d] - self.first_seq[d] + 1) for d in self.last_seq)

    def snapshot(self):
        with self.lock:
            exp = self.expected() or 1
            delivered = sum(self.events_by_device.values())
            el = max(time.time() - self.t0, .001)
            return {
                "connected": self.connected,
                "elapsed": round(el, 1),
                "lines": self.lines,
                "rate": round(self.lines / el, 1),
                "expected": self.expected(),
                "delivered": delivered,
                "clean": self.good,
                "lost": self.lost,
                "unusable": self.unusable,
                "loss_pct": round(100.0 * self.lost / exp, 2),
                "unusable_pct": round(100.0 * self.unusable / max(delivered, 1), 2),
                "clean_pct": round(100.0 * self.good / exp, 2),
                "counts": {k: self.counts.get(k, 0) for k in
                           ["L1","L2","L3","L4","L5","L6","L7"]},
                "fields": dict(self.range_detail),
                "drift": dict(self.drift_fields),
                "devices": self.device_table(),
            }

    def device_table(self):
        now = time.time()
        out = []
        for d in sorted(self.last_arrival):
            idle = now - self.last_arrival[d]
            lost = self.per_device_lost[d]
            got = self.events_by_device[d]
            state = "dark" if idle > SILENCE_ALERT_S else ("drift" if d in self.drift_devices else "live")
            out.append({"id": d, "idle": round(idle, 1), "lost": lost,
                        "got": got, "seq": self.last_seq.get(d, 0), "state": state})
        return out

    def feed(self, raw):
        with self.lock:
            self.connected = True      # a line arrived, so the socket is alive
            self.lines += 1
            try:
                ev = json.loads(raw)
                if not isinstance(ev, dict):
                    raise ValueError("not an object")
            except Exception as e:
                self.counts["L1"] += 1
                self.unusable += 1
                self._issue("L1", None, "line could not be parsed, dropped",
                            raw[:70])
                self.recent.appendleft({"dev": None, "seq": None, "ts": None,
                                        "hr": None, "spo2": None, "act": None,
                                        "batt": None, "temp": None, "steps": None,
                                        "fields": [], "raw": raw[:600],
                                        "ok": False, "unparsed": True})
                return

            dev = ev.get("device_id", "?")
            dirty = False

            missing = REQUIRED - ev.keys()
            extra = ev.keys() - REQUIRED
            if missing or extra:
                self.counts["L5"] += 1
                self.unusable += 1
                dirty = True
                self.drift_devices.add(dev)
                for f in missing: self.drift_fields["-" + f] += 1
                for f in extra:   self.drift_fields["+" + f] += 1
                self._issue("L5", dev,
                            f"missing {sorted(missing) or '-'}, unknown {sorted(extra) or '-'}",
                            "those columns land NULL downstream")
            else:
                self.drift_devices.discard(dev)

            bad = []
            for f, (lo, hi) in RANGES.items():
                if f in ev and isinstance(ev[f], (int, float)):
                    v = ev[f]
                    if (lo is not None and v < lo) or (hi is not None and v > hi):
                        bad.append(f"{f}={v}")
                        self.range_detail[f] += 1
            if bad:
                self.counts["L4"] += 1
                self.unusable += 1
                dirty = True
                self._issue("L4", dev, ", ".join(bad), "physiologically impossible")

            seq = ev.get("seq")
            if isinstance(seq, int):
                self.events_by_device[dev] += 1
                self.first_seq.setdefault(dev, seq)
                if seq in self.seen[dev]:
                    self.counts["L7"] += 1
                    self._issue("L7", dev, f"seq {seq} seen twice", "double-count risk")
                self.seen[dev].add(seq)
                prev = self.last_seq.get(dev)
                if prev is not None and seq > prev + 1:
                    miss = seq - prev - 1
                    self.lost += miss
                    self.per_device_lost[dev] += miss
                    self.counts["L2"] += 1
                    gap = time.time() - self.last_arrival.get(dev, time.time())
                    self._issue("L2", dev, f"seq {prev} -> {seq}, {miss} events lost",
                                f"silent {gap:.1f}s")
                if prev is None or seq > prev:
                    self.last_seq[dev] = seq
            self.last_arrival[dev] = time.time()

            ts = ev.get("ts")
            if isinstance(ts, str):
                try:
                    et = parse_ts(ts)
                except Exception:
                    et = None
                if et:
                    if et < self.watermark:
                        lag = self.watermark - et
                        if lag > ALLOWED_LATENESS_S:
                            self.counts["L6"] += 1
                            self.unusable += 1
                            dirty = True
                            self._issue("L6", dev,
                                        f"seq {seq} is {lag:.1f}s behind the watermark",
                                        "window already closed, dropped")
                    else:
                        self.watermark = et

            if not dirty:
                self.good += 1
            self.recent.appendleft({"dev": dev, "seq": seq, "ts": ts,
                                    "hr": ev.get("heart_rate_bpm", ev.get("hr_bpm")),
                                    "spo2": ev.get("spo2_pct", ev.get("spo2")),
                                    "act": ev.get("activity"),
                                    "batt": ev.get("battery_pct"),
                                    "temp": ev.get("skin_temp_c"),
                                    "steps": ev.get("steps_cumulative"),
                                    "fields": sorted(ev.keys()),
                                    "raw": raw[:600],
                                    "ok": not dirty})

    def watchdog(self):
        with self.lock:
            now = time.time()
            for dev, last in list(self.last_arrival.items()):
                idle = now - last
                if idle > SILENCE_ALERT_S and dev not in self.silent_open:
                    self.silent_open[dev] = last
                    self.counts["L3"] += 1
                    self._issue("L3", dev, f"no data for {idle:.1f}s",
                                "device dark, loss accruing")
                elif idle <= SILENCE_ALERT_S and dev in self.silent_open:
                    dur = now - self.silent_open.pop(dev)
                    self._issue("L3", dev, f"resumed after ~{dur:.1f}s dark", "recovered")


class Reader(threading.Thread):
    daemon = True
    def __init__(self, det, host, port):
        super().__init__()
        self.det, self.host, self.port = det, host, port

    def run(self):
        buf = b""
        while True:
            try:
                s = socket.create_connection((self.host, self.port), timeout=4)
                s.settimeout(0.5)
                with self.det.lock:
                    self.det.connected = True
                buf = b""
                while True:
                    try:
                        chunk = s.recv(65536)
                        if not chunk:
                            break
                        buf += chunk
                        while b"\n" in buf:
                            line, buf = buf.split(b"\n", 1)
                            line = line.strip()
                            if line:
                                self.det.feed(line.decode("utf-8", "replace"))
                    except socket.timeout:
                        continue
            except Exception:
                pass
            with self.det.lock:
                self.det.connected = False
            time.sleep(1.5)


class Pusher(threading.Thread):
    daemon = True
    def __init__(self, det, hub):
        super().__init__()
        self.det, self.hub = det, hub

    def run(self):
        last_wd = 0
        while True:
            time.sleep(0.5)
            now = time.time()
            if now - last_wd >= 0.5:
                self.det.watchdog(); last_wd = now
            self.hub.send("stats", self.det.snapshot())
            with self.det.lock:
                self.hub.send("recent", list(self.det.recent))


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(self, *a):  # quiet
        pass

    # ---------- helpers ----------
    def _send(self, code, body, ctype="application/json"):
        if isinstance(body, str):
            body = body.encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _ctl(self, path, method="GET", body=None):
        url = f"http://{CTL_HOST}:{CTL_PORT}{path}"
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(url, data=data, method=method,
                                     headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=6) as r:
                return 200, r.read()
        except urllib.error.HTTPError as e:
            return e.code, e.read()
        except Exception as e:
            return 503, json.dumps({"ok": False,
                "error": f"emulator control API unreachable on {CTL_HOST}:{CTL_PORT}",
                "detail": str(e)}).encode()

    # ---------- routes ----------
    def do_GET(self):
        p = self.path.split("?")[0]
        if p in ("/", "/index.html"):
            try:
                with open(os.path.join(HERE, "console.html"), "rb") as f:
                    return self._send(200, f.read(), "text/html; charset=utf-8")
            except FileNotFoundError:
                return self._send(500, b"console.html not found next to console.py", "text/plain")
        if p == "/api/status":
            code, body = self._ctl("/status")
            return self._send(code, body)
        if p == "/api/control-record":
            q = self.path.split("?", 1)[1] if "?" in self.path else "limit=40"
            code, body = self._ctl("/control-record?" + q)
            return self._send(code, body)
        if p == "/api/issues":
            with det.lock:
                return self._send(200, json.dumps(list(det.issues)).encode())
        if p == "/stream":
            return self.sse()
        return self._send(404, b'{"error":"not found"}')

    def do_POST(self):
        p = self.path.split("?")[0]
        n = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(n) if n else b""
        try:
            body = json.loads(raw) if raw else {}
        except Exception:
            body = {}
        if p == "/api/detector/reset":
            det.reset()
            return self._send(200, b'{"ok":true}')
        if p.startswith("/api/"):
            code, out = self._ctl("/" + p[len("/api/"):], "POST", body)
            return self._send(code, out)
        return self._send(404, b'{"error":"not found"}')

    def sse(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "keep-alive")
        self.end_headers()
        q = hub.add()
        try:
            self.wfile.write(b": connected\n\n")
            self.wfile.flush()
            self.wfile.write(("data: " + json.dumps(
                {"kind": "stats", "data": det.snapshot()}) + "\n\n").encode())
            self.wfile.flush()
            while True:
                try:
                    msg = q.get(timeout=12)
                except queue.Empty:
                    self.wfile.write(b": ping\n\n")
                    self.wfile.flush()
                    continue
                self.wfile.write(("data: " + msg + "\n\n").encode())
                self.wfile.flush()
        except Exception:
            pass
        finally:
            hub.drop(q)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8080, help="console port")
    ap.add_argument("--emulator-host", default="localhost")
    ap.add_argument("--data-port", type=int, default=9000)
    ap.add_argument("--control-port", type=int, default=9001)
    a = ap.parse_args()

    CTL_HOST, CTL_PORT = a.emulator_host, a.control_port
    hub = Hub()
    det = Detector(hub)
    Reader(det, a.emulator_host, a.data_port).start()
    Pusher(det, hub).start()

    srv = ThreadingHTTPServer(("127.0.0.1", a.port), Handler)
    print(f"\n  Pulse Console   http://localhost:{a.port}")
    print(f"  emulator        tcp {a.emulator_host}:{a.data_port} | http {a.emulator_host}:{a.control_port}")
    print(f"  (start the emulator separately: python3 emulator.py)\n")
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        print("\n  stopped")
