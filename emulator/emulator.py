#!/usr/bin/env python3
"""
Pulse -- synthetic wearable telemetry emulator.

Black-box data source for the Team Drizzle data-platform project
(Northeastern Experience Expo, Autumn 2026).

Students interact ONLY via the documented interfaces:
  * TCP data port    (default 9000): newline-delimited JSON telemetry
  * HTTP control port (default 9001): JSON control API (see README.md)

Stdlib only. No third-party dependencies.
Anomaly selection is deterministic when --seed is given.

Usage:
    python3 emulator.py [--data-port 9000] [--control-port 9001]
                        [--profile normal-10] [--seed 42]
                        [--scenario dropout] [--control-record control-record.jsonl]
"""

import argparse
import datetime
import json
import queue
import random
import signal
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

ACTIVITIES = ("rest", "walk", "run")

# Realistic heart-rate bands per activity (bpm)
HR_BAND = {"rest": (55, 90), "walk": (90, 125), "run": (120, 165)}

SPO2_RANGE = (94.5, 100.0)      # percent
SKIN_TEMP_RANGE = (33.0, 37.5)  # Celsius

# Steps added per emitted event, by activity (approx. per-second cadence)
STEPS_PER_EVENT = {"rest": (0, 1), "walk": (1, 3), "run": (2, 4)}

PROFILES = {
    "normal-10": {"device_count": 10, "events_per_sec_per_device": 1.0},
    "normal-50": {"device_count": 50, "events_per_sec_per_device": 1.0},
    "soak-200": {"device_count": 200, "events_per_sec_per_device": 1.0},
}

SCENARIOS = ("normal", "dropout", "corrupt", "late", "schema-change", "combined")

# Default schema-change mapping: new field name -> old field name
DEFAULT_SCHEMA_MAPPING = {"hr_bpm": "heart_rate_bpm", "spo2": "spo2_pct"}


def utc_now_iso():
    """Current UTC time as ISO-8601 with millisecond precision and Z suffix."""
    return datetime.datetime.now(datetime.timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


# ---------------------------------------------------------------------------
# Virtual wearable device
# ---------------------------------------------------------------------------

class Device:
    """One simulated wearable. Produces realistic, slowly drifting telemetry."""

    def __init__(self, index, rng):
        self.device_id = "pulse-dev-%03d" % (index + 1)
        self.seq = 0
        self.activity = rng.choice(ACTIVITIES)
        lo, hi = HR_BAND[self.activity]
        self.heart_rate = rng.uniform(lo, hi)
        self.spo2 = rng.uniform(96.5, 99.5)
        self.steps = rng.randint(0, 20000)
        self.skin_temp = rng.uniform(34.5, 36.0)
        self.battery = round(rng.uniform(45.0, 100.0), 1)

    def make_event(self, rng, ts):
        # Occasional natural activity transitions (~2% per emitted event)
        if rng.random() < 0.02:
            self.activity = rng.choice([a for a in ACTIVITIES if a != self.activity])

        lo, hi = HR_BAND[self.activity]
        target = rng.uniform(lo, hi)
        self.heart_rate += (target - self.heart_rate) * 0.3 + rng.uniform(-1.5, 1.5)
        self.heart_rate = round(max(45.0, min(175.0, self.heart_rate)), 1)

        self.spo2 = round(max(SPO2_RANGE[0], min(SPO2_RANGE[1],
                              self.spo2 + rng.uniform(-0.25, 0.25))), 1)

        s_lo, s_hi = STEPS_PER_EVENT[self.activity]
        self.steps += rng.randint(s_lo, s_hi)

        temp_target = 36.2 if self.activity == "run" else 35.2
        self.skin_temp += (temp_target - self.skin_temp) * 0.1 + rng.uniform(-0.1, 0.1)
        self.skin_temp = round(max(SKIN_TEMP_RANGE[0],
                                  min(SKIN_TEMP_RANGE[1], self.skin_temp)), 1)

        self.battery = round(max(5.0, self.battery - rng.uniform(0.0, 0.004)), 1)

        self.seq += 1
        return {
            "device_id": self.device_id,
            "ts": ts,
            "seq": self.seq,
            "heart_rate_bpm": self.heart_rate,
            "spo2_pct": self.spo2,
            "steps_cumulative": self.steps,
            "skin_temp_c": self.skin_temp,
            "battery_pct": self.battery,
            "activity": self.activity,
        }

# ---------------------------------------------------------------------------
# Emulator core: producer thread, TCP fan-out, failure injection
# ---------------------------------------------------------------------------

class Emulator:
    def __init__(self, host="0.0.0.0", data_port=9000, control_port=9001,
                 seed=None, control_record="control-record.jsonl"):
        self.host = host
        self.data_port = data_port
        self.control_port = control_port
        self.rng = random.Random(seed)
        self.seed = seed

        self._lock = threading.Lock()
        self._running = False
        self._tcp_running = False
        self._started_at = None

        self._devices = []
        self._profile = dict(PROFILES["normal-10"])
        self._profile_name = "normal-10"

        self._clients = []          # list of queue.Queue, one per TCP client
        self._events_emitted = 0

        # Failure-injection state
        self._silenced = {}         # device_id -> resume monotonic time
        self._corrupt_remaining = 0
        self._corrupt_mode = "mixed"
        self._late_remaining = 0
        self._late_delay_s = 5.0
        self._late_buffer = []      # list of (emit_at_monotonic, bytes)
        self._schema_until = 0.0    # monotonic; 0 == inactive
        self._schema_mapping = dict(DEFAULT_SCHEMA_MAPPING)
        self._active_failures = []  # human-readable list for /status

        self._anomaly_counter = 0
        self._control_record_path = control_record
        self._record_lock = threading.Lock()

    # -- control record ----------------------------------------------------
    def _next_anomaly_id(self):
        self._anomaly_counter += 1
        return "a-%04d" % self._anomaly_counter

    def record(self, kind, scenario, details):
        """Append one JSON line to the control record (ground truth log)."""
        entry = {
            "ts": utc_now_iso(),
            "kind": kind,            # lifecycle | anomaly | control
            "scenario": scenario,
            "anomaly_id": self._next_anomaly_id(),
            "details": details,
        }
        line = json.dumps(entry)
        with self._record_lock:
            with open(self._control_record_path, "a", encoding="utf-8") as fh:
                fh.write(line + "\n")
        return entry["anomaly_id"]

    # -- lifecycle ---------------------------------------------------------
    def apply_profile(self, device_count, events_per_sec_per_device, name="custom"):
        with self._lock:
            self._profile = {"device_count": int(device_count),
                             "events_per_sec_per_device": float(events_per_sec_per_device)}
            self._profile_name = name
            self._devices = [Device(i, self.rng)
                             for i in range(self._profile["device_count"])]
            self._silenced = {}
        self.record("control", "profile",
                    {"profile": name, "device_count": self._profile["device_count"],
                     "events_per_sec_per_device":
                         self._profile["events_per_sec_per_device"]})

    def start(self):
        if self._running:
            return
        if not self._devices:
            self._devices = [Device(i, self.rng)
                             for i in range(self._profile["device_count"])]
        self._running = True
        self._tcp_running = True
        self._started_at = time.monotonic()
        threading.Thread(target=self._produce, daemon=True).start()
        threading.Thread(target=self._serve_data, daemon=True).start()
        self.record("lifecycle", "normal",
                    {"event": "stream_started", "profile": self._profile_name,
                     "data_port": self.data_port})

    def stop(self):
        self._running = False
        self._tcp_running = False
        self.record("lifecycle", "normal", {"event": "stream_stopped"})

    def reset(self):
        with self._lock:
            for device_id in list(self._silenced):
                dev = next((d for d in self._devices
                            if d.device_id == device_id), None)
                self.record("anomaly", "dropout",
                            {"device_id": device_id, "event": "dropout_end",
                             "last_missing_seq": dev.seq if dev else None,
                             "note": "dropout ended by reset"})
            self._silenced = {}
            self._corrupt_remaining = 0
            self._late_remaining = 0
            self._late_buffer = []
            self._schema_until = 0.0
            self._active_failures = []
        self.record("control", "normal", {"event": "reset_to_normal"})

    # -- failure injection -------------------------------------------------
    def inject(self, scenario, params=None):
        params = params or {}
        if scenario == "normal":
            self.reset()
            return {"ok": True, "scenario": "normal"}

        if scenario == "dropout":
            device_id = params.get("device_id") or self.rng.choice(
                [d.device_id for d in self._devices])
            window_s = float(params.get("window_s", 10))
            dev = next(d for d in self._devices if d.device_id == device_id)
            with self._lock:
                self._silenced[device_id] = time.monotonic() + window_s
                self._active_failures.append(
                    "dropout %s for %.0fs" % (device_id, window_s))
            aid = self.record("anomaly", "dropout",
                              {"device_id": device_id, "window_s": window_s,
                               "first_missing_seq": dev.seq + 1,
                               "note": "device silent; internal seq keeps counting"})
            return {"ok": True, "anomaly_id": aid, "device_id": device_id}

        if scenario == "corrupt":
            count = int(params.get("count", 5))
            self._corrupt_mode = params.get("mode", "mixed")
            assert self._corrupt_mode in ("malformed", "out_of_range", "mixed")
            with self._lock:
                self._corrupt_remaining += count
                self._active_failures.append(
                    "corrupt payloads: %d remaining (mode=%s)"
                    % (self._corrupt_remaining, self._corrupt_mode))
            aid = self.record("anomaly", "corrupt",
                              {"count": count, "mode": self._corrupt_mode,
                               "note": "corrupt line replaces the device's normal "
                                       "event for that tick"})
            return {"ok": True, "anomaly_id": aid, "count": count}

        if scenario == "late":
            count = int(params.get("count", 10))
            self._late_delay_s = float(params.get("delay_s", 5.0))
            with self._lock:
                self._late_remaining += count
                self._active_failures.append(
                    "late/out-of-order: %d events delayed by %.1fs"
                    % (self._late_remaining, self._late_delay_s))
            aid = self.record("anomaly", "late",
                              {"count": count, "delay_s": self._late_delay_s,
                               "note": "delayed events keep original ts+seq, so "
                                       "they arrive out of order"})
            return {"ok": True, "anomaly_id": aid, "count": count}

        if scenario == "schema-change":
            window_s = float(params.get("window_s", 15))
            mapping = params.get("mapping", DEFAULT_SCHEMA_MAPPING)
            with self._lock:
                self._schema_until = time.monotonic() + window_s
                self._schema_mapping = dict(mapping)
                self._active_failures.append(
                    "schema-change for %.0fs: %s" % (window_s, mapping))
            aid = self.record("anomaly", "schema-change",
                              {"window_s": window_s, "mapping": mapping,
                               "note": "new field names appear, old ones dropped; "
                                       "reverts automatically when the window ends"})
            return {"ok": True, "anomaly_id": aid, "mapping": mapping}

        if scenario == "combined":
            results = []
            results.append(self.inject(
                "dropout", {"window_s": params.get("dropout_window_s", 12)}))
            results.append(self.inject(
                "corrupt", {"count": params.get("corrupt_count", 6)}))
            results.append(self.inject(
                "late", {"count": params.get("late_count", 8),
                         "delay_s": params.get("late_delay_s", 4)}))
            results.append(self.inject(
                "schema-change",
                {"window_s": params.get("schema_window_s", 10)}))
            self.record("control", "combined",
                        {"event": "combined_scenario_started",
                         "sub_anomaly_ids": [r.get("anomaly_id") for r in results]})
            return {"ok": True, "scenario": "combined", "parts": results}

        raise ValueError("unknown scenario: %r (choose from %s)"
                         % (scenario, ", ".join(SCENARIOS)))

    # -- producer ----------------------------------------------------------
    def _is_silenced(self, device_id):
        resume_at = self._silenced.get(device_id)
        if resume_at is None:
            return False
        if time.monotonic() >= resume_at:
            dev = next(d for d in self._devices if d.device_id == device_id)
            with self._lock:
                del self._silenced[device_id]
                self._active_failures = [f for f in self._active_failures
                                        if not f.startswith("dropout " + device_id)]
            self.record("anomaly", "dropout",
                        {"device_id": device_id, "event": "dropout_end",
                         "last_missing_seq": dev.seq,
                         "note": "device resumed emitting"})
            return False
        return True

    def _flush_late_buffer(self):
        now = time.monotonic()
        due = [item for item in self._late_buffer if item[0] <= now]
        if due:
            self._late_buffer = [item for item in self._late_buffer if item[0] > now]
            for _, payload in sorted(due):
                self._broadcast(payload)

    def _broadcast(self, payload: bytes):
        dead = []
        with self._lock:
            clients = list(self._clients)
        for q in clients:
            try:
                q.put_nowait(payload)
            except queue.Full:
                dead.append(q)
        if dead:
            with self._lock:
                for q in dead:
                    if q in self._clients:
                        self._clients.remove(q)
        self._events_emitted += 1

    def _corrupt_payload(self, event):
        """Build a corrupt line replacing this device's normal event."""
        mode = self._corrupt_mode
        if mode == "mixed":
            mode = self.rng.choice(["malformed", "out_of_range"])
        if mode == "malformed":
            choice = self.rng.random()
            if choice < 0.4:
                raw = b'{"device_id": "%s", "ts": ' % event["device_id"].encode()
            elif choice < 0.7:
                raw = b'NOT-JSON{{{[garbage line from device %s\n' % \
                    event["device_id"].encode()
            else:
                raw = (json.dumps(event)[:40]).encode() + b"\n"
            detail = {"mode": "malformed", "device_id": event["device_id"],
                      "seq_replaced": event["seq"],
                      "note": "line is not valid JSON or is truncated"}
        else:
            bad = dict(event)
            which = self.rng.choice(["heart_rate_bpm", "spo2_pct", "battery_pct"])
            bad[which] = self.rng.choice([9999, -50, 1e9])
            raw = (json.dumps(bad) + "\n").encode()
            detail = {"mode": "out_of_range", "device_id": event["device_id"],
                      "seq_replaced": event["seq"], "field": which,
                      "value": bad[which],
                      "note": "valid JSON but physiologically impossible value"}
        self.record("anomaly", "corrupt", detail)
        return raw if raw.endswith(b"\n") else raw + b"\n"

    def _produce(self):
        while self._running:
            with self._lock:
                devices = list(self._devices)
                rate = self._profile["events_per_sec_per_device"]
            n = max(len(devices), 1)
            interval = 1.0 / max(rate * n, 0.001)
            for dev in devices:
                if not self._running:
                    break
                self._flush_late_buffer()
                if self._is_silenced(dev.device_id):
                    dev.seq += 1  # internal counter keeps running while silent
                    continue
                event = dev.make_event(self.rng, utc_now_iso())

                # late / out-of-order injection
                if self._late_remaining > 0 and self.rng.random() < 0.25:
                    self._late_remaining -= 1
                    payload = (json.dumps(event) + "\n").encode()
                    self._late_buffer.append(
                        (time.monotonic() + self._late_delay_s, payload))
                    self.record("anomaly", "late",
                                {"device_id": event["device_id"],
                                 "seq": event["seq"], "ts": event["ts"],
                                 "delay_s": self._late_delay_s,
                                 "note": "event held back; will arrive out of order"})
                    continue

                # corrupt payload injection (replaces the normal event)
                if self._corrupt_remaining > 0 and self.rng.random() < 0.25:
                    self._corrupt_remaining -= 1
                    self._broadcast(self._corrupt_payload(event))
                    continue

                # schema-change injection
                if time.monotonic() < self._schema_until:
                    event = self._apply_schema_change(event)

                self._broadcast((json.dumps(event) + "\n").encode())
                time.sleep(interval)
            # schema window may have ended mid-cycle: log the revert once
            if self._schema_until and time.monotonic() >= self._schema_until:
                with self._lock:
                    self._schema_until = 0.0
                    self._active_failures = [f for f in self._active_failures
                                             if not f.startswith("schema-change")]
                self.record("anomaly", "schema-change",
                            {"event": "schema_reverted",
                             "note": "field names restored to the documented schema"})

    def _apply_schema_change(self, event):
        with self._lock:
            mapping = dict(self._schema_mapping)
        renamed = {}
        for key, value in event.items():
            new_key = None
            for new_name, old_name in mapping.items():
                if key == old_name:
                    new_key = new_name
                    break
            renamed[new_key or key] = value
        return renamed

    # -- TCP data server ---------------------------------------------------
    def _serve_data(self):
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((self.host, self.data_port))
        srv.listen(50)
        srv.settimeout(0.5)
        while self._tcp_running:
            try:
                conn, _addr = srv.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            threading.Thread(target=self._handle_client, args=(conn,),
                             daemon=True).start()
        srv.close()

    def _handle_client(self, conn):
        q = queue.Queue(maxsize=10000)
        with self._lock:
            self._clients.append(q)
        try:
            while self._running:
                try:
                    payload = q.get(timeout=0.5)
                except queue.Empty:
                    continue
                conn.sendall(payload)
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass
        finally:
            with self._lock:
                if q in self._clients:
                    self._clients.remove(q)
            try:
                conn.close()
            except OSError:
                pass

    # -- status ------------------------------------------------------------
    def status(self):
        with self._lock:
            active = list(self._active_failures)
            silenced = list(self._silenced.keys())
        uptime = (time.monotonic() - self._started_at) if self._started_at else 0.0
        return {
            "running": self._running,
            "profile": self._profile_name,
            "device_count": self._profile["device_count"],
            "events_per_sec_per_device":
                self._profile["events_per_sec_per_device"],
            "events_emitted": self._events_emitted,
            "uptime_s": round(uptime, 1),
            "connected_clients": len(self._clients),
            "active_failures": active,
            "silenced_devices": silenced,
            "late_buffered": len(self._late_buffer),
            "seed": self.seed,
            "data_port": self.data_port,
            "control_record": self._control_record_path,
        }

# ---------------------------------------------------------------------------
# HTTP control API
# ---------------------------------------------------------------------------

class ControlHandler(BaseHTTPRequestHandler):
    emulator = None  # set in main()

    def log_message(self, fmt, *args):  # keep control-port logs quiet
        pass

    def _send(self, code, obj):
        body = json.dumps(obj, indent=2).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self):
        length = int(self.headers.get("Content-Length") or 0)
        if not length:
            return {}
        try:
            return json.loads(self.rfile.read(length).decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            return None

    def do_GET(self):
        emu = self.emulator
        path = self.path.split("?")[0]
        if path == "/":
            self._send(200, {
                "service": "pulse-emulator",
                "description": "Synthetic wearable telemetry source (black box). "
                               "Telemetry: TCP port %d (newline-delimited JSON). "
                               "Full docs: README.md." % emu.data_port,
                "endpoints": [
                    "GET  /status",
                    "GET  /control-record?limit=50",
                    "POST /profile  {\"preset\": \"normal-10\"}  or  "
                    "{\"device_count\": N, \"events_per_sec_per_device\": R}",
                    "POST /start",
                    "POST /stop",
                    "POST /inject  {\"scenario\": \"dropout|corrupt|late|"
                    "schema-change|combined|normal\", \"params\": {...}}",
                    "POST /reset",
                ],
                "profiles": list(PROFILES.keys()),
                "scenarios": list(SCENARIOS),
            })
        elif path == "/status":
            self._send(200, emu.status())
        elif path == "/control-record":
            limit = 50
            if "limit=" in self.path:
                try:
                    limit = max(1, int(self.path.split("limit=")[1].split("&")[0]))
                except ValueError:
                    pass
            try:
                with open(emu._control_record_path, encoding="utf-8") as fh:
                    lines = fh.readlines()
            except FileNotFoundError:
                lines = []
            entries = [json.loads(line) for line in lines[-limit:] if line.strip()]
            self._send(200, {"entries": entries, "count": len(entries)})
        else:
            self._send(404, {"ok": False, "error": "unknown endpoint: " + path})

    def do_POST(self):
        emu = self.emulator
        path = self.path.split("?")[0]
        body = self._read_json()
        if body is None:
            self._send(400, {"ok": False, "error": "invalid JSON body"})
            return
        try:
            if path == "/profile":
                if "preset" in body:
                    preset = body["preset"]
                    if preset not in PROFILES:
                        raise ValueError("unknown preset %r (choose from %s)"
                                         % (preset, ", ".join(PROFILES)))
                    p = PROFILES[preset]
                    emu.apply_profile(p["device_count"],
                                      p["events_per_sec_per_device"], preset)
                else:
                    emu.apply_profile(body["device_count"],
                                      body.get("events_per_sec_per_device", 1.0))
                self._send(200, {"ok": True, "status": emu.status()})
            elif path == "/start":
                emu.start()
                self._send(200, {"ok": True, "status": emu.status()})
            elif path == "/stop":
                emu.stop()
                self._send(200, {"ok": True, "status": emu.status()})
            elif path == "/inject":
                scenario = body.get("scenario", "normal")
                result = emu.inject(scenario, body.get("params"))
                self._send(200, result)
            elif path == "/reset":
                emu.reset()
                self._send(200, {"ok": True, "status": emu.status()})
            else:
                self._send(404, {"ok": False, "error": "unknown endpoint: " + path})
        except (ValueError, KeyError, AssertionError) as exc:
            self._send(400, {"ok": False, "error": str(exc)})


# ---------------------------------------------------------------------------
# main
# ---------------------------------------------------------------------------

def main():
    ap = argparse.ArgumentParser(
        description="Pulse synthetic wearable telemetry emulator (black box).")
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--data-port", type=int, default=9000)
    ap.add_argument("--control-port", type=int, default=9001)
    ap.add_argument("--seed", type=int, default=None,
                    help="RNG seed; makes anomaly selection deterministic")
    ap.add_argument("--profile", default="normal-10", choices=list(PROFILES),
                    help="device profile preset")
    ap.add_argument("--scenario", default="normal", choices=list(SCENARIOS),
                    help="failure scenario to inject automatically at startup")
    ap.add_argument("--control-record", default="control-record.jsonl",
                    help="path of the JSONL ground-truth anomaly log")
    args = ap.parse_args()

    emu = Emulator(host=args.host, data_port=args.data_port,
                   control_port=args.control_port, seed=args.seed,
                   control_record=args.control_record)
    p = PROFILES[args.profile]
    emu.apply_profile(p["device_count"], p["events_per_sec_per_device"],
                      args.profile)

    ControlHandler.emulator = emu
    httpd = ThreadingHTTPServer((args.host, args.control_port), ControlHandler)

    def _shutdown(signum, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    emu.start()
    if args.scenario != "normal":
        try:
            result = emu.inject(args.scenario, {})
            print("startup scenario %r injected: %s"
                  % (args.scenario, json.dumps(result)))
        except ValueError as exc:
            print("startup scenario failed:", exc)

    print("Pulse emulator running: data=tcp://%s:%d control=http://%s:%d "
          "(Ctrl-C to stop)"
          % (args.host, args.data_port, args.host, args.control_port))
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        emu.stop()
        httpd.shutdown()


if __name__ == "__main__":
    main()
