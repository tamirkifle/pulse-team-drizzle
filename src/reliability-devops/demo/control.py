#!/usr/bin/env python3
"""REL-08: the control endpoint behind the buttons on the Pulse Demo dashboard.

    make demo                       # the core stack + this service + the demo dashboard
    curl -s localhost:9110/status   # what it is doing

It runs only the failures the drills test (REL-04, drill.py), and only one at a time:

  POST /f1          inject 50 corrupt events and a 15 s field rename (F1)
  POST /f1/recover  the ADR-0009 operator steps: alias map, `pulsectl dlq replay`
  POST /f2          kill the Flink TaskManager (F2)
  POST /f2/recover  start it again; Flink restores its checkpoint
  POST /new-run     reset the emulator and start a fresh run (DEMO_PROFILE)
  POST /reset       clear everything: emulator failures, TaskManager, alias map

There is no "kill any container": a failure nobody tested is not shown to an audience.
Each step is posted to Grafana as an annotation tagged pulse-demo, so the dashboard's
demo log and its time series show what was pressed and what the pipeline did.

Safety. The port is published on 127.0.0.1 only. A POST needs the X-Grafana-Action
header, which Grafana's actions send; a custom header makes the browser ask first
(CORS preflight), and only the Grafana origins in ALLOWED_ORIGINS get a yes, so another
web page cannot press the buttons. The service holds the Docker socket, and it uses
it for exactly three calls on two fixed containers: kill and start the TaskManager,
and read the alias map inside the validator.
"""
import datetime
import http.client
import http.server
import json
import os
import pathlib
import socket
import subprocess
import sys
import threading
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request

HERE = pathlib.Path(__file__).resolve().parent
SRC = HERE.parents[1]                      # src/, mounted at /pulse/src in the container
sys.path.insert(0, str(SRC / "reliability-devops" / "drills"))
sys.path.insert(0, str(SRC / "tools" / "bench"))
import drill                                # noqa: E402  the F1/F2 steps, as the drills run them
from pulse_stack import CHECKPOINT_S, FLINK_JOB, STALE_S, lag_threshold   # noqa: E402

PORT = int(os.getenv("PORT", "9110"))
EMULATOR = os.getenv("EMULATOR_URL", "http://emulator:9001")
PROMETHEUS = os.getenv("PROMETHEUS_URL", "http://prometheus:9090")
FLINK = os.getenv("FLINK_URL", "http://flink-jobmanager:8081")
GRAFANA = os.getenv("GRAFANA_URL", "http://grafana:3000")
GRAFANA_AUTH = (os.getenv("GRAFANA_USER", "admin"), os.getenv("GRAFANA_PASSWORD", "admin"))
DOCKER_SOCKET = os.getenv("DOCKER_SOCKET", "/var/run/docker.sock")
TASKMANAGER = os.getenv("TASKMANAGER_CONTAINER", "pulse-flink-taskmanager")
VALIDATOR = os.getenv("VALIDATOR_CONTAINER", "pulse-validator")
PULSECTL = os.getenv("PULSECTL", "/app/pulsectl.py")
PROFILE = os.getenv("DEMO_PROFILE", "soak-200")
ALLOWED_ORIGINS = {o.strip().rstrip("/") for o in
                   os.getenv("ALLOWED_ORIGINS", "http://localhost:3000,http://127.0.0.1:3000").split(",")
                   if o.strip()}
TAG = "pulse-demo"             # a step: a line on the time series
LOG = "pulse-demo-log"         # in the dashboard's demo log (steps, and refused presses)
BAND = "pulse-demo-band"       # a failure, from inject to recovered: a shaded band only


def log(msg):
    print(f"{time.strftime('%H:%M:%S')}  {msg}", flush=True)


# ------------------------------------------------------------------ plumbing
def http_json(url, body=None, method=None, auth=None, timeout=10):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    if auth:
        import base64
        token = base64.b64encode(f"{auth[0]}:{auth[1]}".encode()).decode()
        req.add_header("Authorization", f"Basic {token}")
    with urllib.request.urlopen(req, timeout=timeout) as r:
        raw = r.read()
    return json.loads(raw) if raw else {}


def prom(expr):
    """The instant value of a single-series PromQL expression, or None."""
    q = urllib.parse.urlencode({"query": expr})
    res = http_json(f"{PROMETHEUS}/api/v1/query?{q}")["data"]["result"]
    return float(res[0]["value"][1]) if res else None


def job_state():
    jobs = http_json(f"{FLINK}/jobs/overview")["jobs"]
    live = [j["state"] for j in jobs if j["name"] == FLINK_JOB
            and j["state"] not in ("CANCELED", "FINISHED", "FAILED")]
    return live[0] if live else None


def psql(sql, params=None):
    import psycopg
    with psycopg.connect(autocommit=True, connect_timeout=5) as conn:   # PG* from the environment
        return conn.execute(sql, params).fetchall()


def scalar(sql, params=None):
    rows = psql(sql, params)
    return rows[0][0] if rows and rows[0][0] is not None else None


def db_now():
    return float(scalar("SELECT extract(epoch FROM clock_timestamp())"))


def freshness():
    """The live view's Freshness stat (live-view.json)."""
    v = scalar("SELECT extract(epoch FROM now() - max(ts)) FROM device_state")
    return None if v is None else float(v)


def current_run():
    return scalar("SELECT run_id FROM ingest_ledger WHERE event = 'run_started' "
                  "ORDER BY logged_at DESC LIMIT 1")


class _UnixConnection(http.client.HTTPConnection):
    def __init__(self, path, timeout):
        super().__init__("localhost", timeout=timeout)
        self._path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self._path)


def docker(method, path, body=None, timeout=30):
    """One Docker Engine API call over the socket: (status, body bytes)."""
    conn = _UnixConnection(DOCKER_SOCKET, timeout)
    try:
        data = None if body is None else json.dumps(body).encode()
        conn.request(method, path, body=data, headers={"Content-Type": "application/json"})
        r = conn.getresponse()
        return r.status, r.read()
    finally:
        conn.close()


def running(container):
    status, body = docker("GET", f"/containers/{container}/json")
    return status == 200 and json.loads(body)["State"]["Running"]


def kill_taskmanager():
    """`docker compose kill flink-taskmanager`: Docker counts it as a manual stop, so
    unless-stopped does not bring it back (drill.py F2)."""
    status, body = docker("POST", f"/containers/{TASKMANAGER}/kill")
    if status not in (204, 304):
        raise RuntimeError(f"kill {TASKMANAGER}: HTTP {status} {body[:200]!r}")


def start_taskmanager():
    status, body = docker("POST", f"/containers/{TASKMANAGER}/start")
    if status not in (204, 304):
        raise RuntimeError(f"start {TASKMANAGER}: HTTP {status} {body[:200]!r}")


def demux(stream):
    """stdout of a non-TTY exec. Docker frames it: 1 byte stream id (1 stdout, 2 stderr),
    3 zero bytes, a 4-byte big-endian length, then that many bytes. Without a TTY the
    bytes are the file's own (a TTY would turn \\n into \\r\\n)."""
    out, i = bytearray(), 0
    while i + 8 <= len(stream):
        kind, size = stream[i], int.from_bytes(stream[i + 4:i + 8], "big")
        if kind == 1:
            out += stream[i + 8:i + 8 + size]
        i += 8 + size
    return bytes(out)


def validator_reads(path):
    """The file as the validator's container sees it (drill.validator_sees)."""
    status, body = docker("POST", f"/containers/{VALIDATOR}/exec",
                          {"Cmd": ["cat", path], "AttachStdout": True, "AttachStderr": True,
                           "Tty": False})
    if status != 201:
        return None
    exec_id = json.loads(body)["Id"]
    status, out = docker("POST", f"/exec/{exec_id}/start", {"Detach": False, "Tty": False})
    return demux(out).decode(errors="replace") if status == 200 else None


def annotate(text, tags=(), region_of=None, kind=(TAG, LOG)):
    """Post a Grafana annotation; returns its id, or None if Grafana did not take it.
    region_of=<id> instead closes that annotation's region at now."""
    try:
        if region_of is not None:
            http_json(f"{GRAFANA}/api/annotations/{region_of}",
                      {"timeEnd": int(time.time() * 1000)}, method="PATCH", auth=GRAFANA_AUTH)
            return region_of
        out = http_json(f"{GRAFANA}/api/annotations",
                        {"time": int(time.time() * 1000),
                         "tags": [*([kind] if isinstance(kind, str) else kind), *tags], "text": text},
                        auth=GRAFANA_AUTH)
        return out.get("id")
    except (OSError, urllib.error.URLError, ValueError) as e:
        log(f"annotation not posted ({e}): {text}")
        return None


def leaked_renames():
    """The F1 renames still in aliases.json: left by a recovery that did not finish."""
    current = json.loads(drill.ALIASES.read_bytes())
    return sorted(set(drill.F1_ALIASES) & set(current.get("aliases", {})))


def without_renames(current, renames=drill.F1_ALIASES):
    """The alias map with the F1 renames taken out and its version raised
    (valid-events.md#rules: raise `version` with every change); drill.with_renames undone."""
    aliases = {k: v for k, v in current.get("aliases", {}).items() if renames.get(k) != v}
    return {"version": int(current.get("version", 0)) + 1, "aliases": aliases}


def pulsectl(*args, timeout=120):
    return subprocess.run([sys.executable, "-u", PULSECTL, *args], capture_output=True,
                          text=True, timeout=timeout)


# ------------------------------------------------------------------ state
class Refused(Exception):
    """A button pressed at the wrong time: 409, and the message says what to press."""


class Demo:
    """One failure at a time, as the drills test them. `failure` is None, "f1" or "f2";
    `busy` names a step that is still running (a recovery or a new run)."""

    def __init__(self):
        self.lock = threading.Lock()
        self.failure = None
        self.busy = None
        self.f1 = None            # {run_id, t0_db, head, region, reverted}
        self.f2 = None            # {run_id, t0, before, region, threshold}
        self.events = []          # the last steps, newest last, for GET /status

    # -- bookkeeping
    def note(self, text, tags=()):
        """Log a step, keep it for GET /status, and post it to the dashboard."""
        log(text)
        self.events = (self.events + [{"at": datetime.datetime.now(datetime.timezone.utc)
                                       .isoformat(timespec="seconds"), "text": text}])[-20:]
        return annotate(text, tags)

    def status(self):
        return {"failure": self.failure, "busy": self.busy, "profile": PROFILE,
                "events": self.events}

    def _claim(self, name):
        """Take the state for a step that starts something (a failure or a new run);
        raise Refused if a step is still running or a failure is not recovered yet."""
        with self.lock:
            if self.busy:
                raise Refused(f"Wait: {self.busy} is still running")
            if self.failure:
                raise Refused(f"One failure at a time: recover {self.failure.upper()} first "
                              f"(or press Reset)")
            self.busy = name

    def _release(self, failure=...):
        with self.lock:
            self.busy = None
            if failure is not ...:
                self.failure = failure

    def _background(self, target, *args):
        def run():
            try:
                target(*args)
            except Exception as e:          # a watcher must never take the service down
                self.note(f"{target.__name__} stopped: {type(e).__name__}: {e}", ("error",))
                traceback.print_exc()
        threading.Thread(target=run, name=target.__name__, daemon=True).start()

    def sync_with_stack(self):
        """On start: a TaskManager that is not running is an F2 in progress."""
        try:
            if not running(TASKMANAGER):
                self.failure = "f2"
                log("the TaskManager is not running: F2 is in progress (press Recover F2)")
        except OSError as e:
            log(f"Docker socket not reachable ({e}): F2 buttons will fail")
        if leaked_renames():
            log("aliases.json still maps the F1 renames: an F1 recovery was interrupted; "
                "Reset takes them out")

    # -- F1
    def f1_inject(self):
        self._claim("F1")
        try:
            if not running(VALIDATOR):
                raise Refused("The validator is not running: make demo first")
            leaked = leaked_renames()
            if leaked:
                raise Refused(f"aliases.json already maps {leaked}: press Reset first")
            run_id, t0_db = current_run(), db_now()
            head = drill.num(http_json(f"{EMULATOR}/inject", {"scenario": "corrupt",
                                                              "params": drill.F1_CORRUPT})["anomaly_id"])
            http_json(f"{EMULATOR}/inject", {"scenario": "schema-change", "params": drill.F1_RENAME})
        except Exception:
            self._release()
            raise
        self.note(f"F1 · bad data: {drill.F1_CORRUPT['count']} corrupt events and a "
                  f"{drill.F1_RENAME['window_s']} s field rename", ("f1",))
        region = annotate("F1 · bad data until recovered", ("f1",), kind=BAND)
        self.f1 = {"run_id": run_id, "t0_db": t0_db, "t0": time.time(), "head": head,
                   "region": region, "reverted": False}
        self._release(failure="f1")
        self._background(self._watch_f1, self.f1)
        return (f"F1 injected: {drill.F1_CORRUPT['count']} corrupt events and a "
                f"{drill.F1_RENAME['window_s']} s field rename. Watch the validator and the DLQ.")

    def _reverted(self, f1):
        if f1["head"] is None:                # an F1 from before a restart: is a rename still on?
            status = http_json(f"{EMULATOR}/status")
            return not any("schema" in json.dumps(f) for f in status.get("active_failures", []))
        entries = drill.entries_after(http_json(f"{EMULATOR}/control-record?limit=5000")
                                      .get("entries", []), f1["head"])
        return any(e.get("details", {}).get("event") == "schema_reverted" for e in entries)

    def _watch_f1(self, f1):
        since = "run_id = %s AND dlq_at >= to_timestamp(%s)"
        detected = False
        while time.time() - f1["t0"] < 120 and self.f1 is f1:
            n = scalar(f"SELECT count(*) FROM dlq_events WHERE {since}", (f1["run_id"], f1["t0_db"])) or 0
            if n and not detected:
                detected = True
                self.note(f"F1 · detected after {time.time() - f1['t0']:.1f} s: "
                          f"the DLQ has rows (target: 2 min)", ("f1",))
            if self._reverted(f1):
                f1["reverted"] = True
                by = dict(psql(f"SELECT reason_code, count(*) FROM dlq_events WHERE {since} "
                               f"GROUP BY 1", (f1["run_id"], f1["t0_db"])))
                parts = ", ".join(f"{v} {k}" for k, v in sorted(by.items(), key=lambda kv: -kv[1]))
                self.note(f"F1 · rename over: in the DLQ {parts or 'nothing yet'}. "
                          f"Press Recover F1 to replay the renamed events", ("f1",))
                return
            time.sleep(1)

    def f1_recover(self):
        with self.lock:
            if self.busy:
                raise Refused(f"Wait: {self.busy} is still running")
            if self.failure == "f2":
                raise Refused("One failure at a time: recover F2 first (or press Reset)")
            f1 = self.f1
            if f1 is None:
                # After a restart of this service the F1 is forgotten, but its rows are
                # still in the DLQ: replay the run's renamed rows that are not replayed yet.
                run_id = current_run()
                waiting = scalar("SELECT count(*) FROM dlq_events WHERE run_id = %s AND "
                                 "reason_code = 'missing_field' AND replayed_at IS NULL", (run_id,))
                if not waiting:
                    raise Refused("Nothing to replay: inject F1 first")
                f1 = {"run_id": run_id, "t0_db": 0.0, "t0": time.time(), "head": None,
                      "region": None, "reverted": True}
                self.f1, self.failure = f1, "f1"
            self.busy = "Recover F1"
        self._background(self._recover_f1, f1)
        return "F1 recovery started: alias map, then dlq replay. Watch the demo log."

    def _recover_f1(self, f1):
        try:
            deadline = time.time() + 40
            if not (f1["reverted"] or self._reverted(f1)):
                self.note("F1 · recovery waits for the rename to end", ("f1",))
                while not self._reverted(f1):
                    if time.time() > deadline:
                        self.note("F1 · the rename did not end within 40 s; recovery not run", ("f1",))
                        self._release()
                        return
                    time.sleep(1)
            t1 = time.time()
            original = drill.ALIASES.read_bytes()
            new = (json.dumps(drill.with_renames(json.loads(original))) + "\n").encode()
            drill.write_aliases(new)
            try:
                while validator_reads(drill.CONTAINER_ALIASES) != new.decode():
                    if time.time() - t1 > 30:
                        self.note("F1 · the validator did not see the alias map within 30 s", ("f1",))
                        self._release()
                        return
                    time.sleep(0.2)
                self.note(f"F1 · operator step: alias map v{json.loads(new)['version']} "
                          f"maps {', '.join(f'{a}→{b}' for a, b in drill.F1_ALIASES.items())}", ("f1",))
                rows = psql("SELECT device_id, seq, reason_code FROM dlq_events "
                            "WHERE run_id = %s AND dlq_at >= to_timestamp(%s)",
                            (f1["run_id"], f1["t0_db"]))
                want = drill.renamed_keys([(d, s, r) for d, s, r in rows])
                sent, code = 0, None
                for _attempt in (1, 2):               # exit 1: run it again, once (drill.dlq_replay)
                    out = pulsectl("dlq", "replay", "--run", f1["run_id"], "--reason", "missing_field")
                    code = out.returncode
                    sent += sum(int(line.split(": replayed ")[1].split()[0])
                                for line in out.stdout.splitlines() if ": replayed " in line)
                    if code != 1:
                        break
                if code != 0:
                    self.note(f"F1 · dlq replay exit {code}: {(out.stderr or out.stdout).strip()[-160:]}",
                              ("f1", "error"))
                    self._release()
                    return
                self.note(f"F1 · operator step: dlq replay sent {sent} renamed events back to raw-events",
                          ("f1",))
                got = set()
                while time.time() - t1 < drill.RECOVER_S:
                    got = {(d, int(s)) for d, s in psql(
                        "SELECT device_id, seq FROM telemetry WHERE run_id = %s AND origin = 'dlq_replay'",
                        (f1["run_id"],))}
                    if want <= got:
                        break
                    time.sleep(1)
            finally:
                drill.write_aliases(original)          # as drill.recover_f1 puts it back
            stored = len(want & got)
            corrupt = int(scalar("SELECT count(*) FROM dlq_events WHERE run_id = %s AND dlq_at >= "
                                 "to_timestamp(%s) AND reason_code <> 'missing_field'",
                                 (f1["run_id"], f1["t0_db"])) or 0)
            if want and want <= got:
                self.note(f"F1 · recovered in {time.time() - t1:.1f} s: {stored} renamed events stored "
                          f"(origin dlq_replay); {corrupt} corrupt events stay in the DLQ, as they should",
                          ("f1", "recovered"))
                if f1["region"]:
                    annotate("", region_of=f1["region"])
                self.f1 = None
                self._release(failure=None)
            else:
                self.note(f"F1 · {len(want - got)} of {len(want)} renamed events not stored within "
                          f"{drill.RECOVER_S} s; press Recover F1 again or Reset", ("f1", "error"))
                self._release()
        except Exception:
            self._release()
            raise

    # -- F2
    def f2_kill(self):
        self._claim("F2")
        try:
            if not running(TASKMANAGER):
                raise Refused("The Flink TaskManager is already down: press Recover F2")
            if job_state() != "RUNNING":
                raise Refused(f"The Flink job is not RUNNING yet ({job_state()}): wait a few seconds")
            run_id = current_run()
            threshold = lag_threshold(prom(drill.INGEST_RATE))
            before = dict(psql("SELECT device_id, max(seq) FROM telemetry WHERE run_id = %s "
                               "AND ts > now() - interval '5 minutes' GROUP BY 1", (run_id,)))
            kill_taskmanager()
        except Exception:
            self._release()
            raise
        self.note("F2 · Flink TaskManager killed", ("f2",))
        region = annotate("F2 · Flink down until the live view is fresh again", ("f2",), kind=BAND)
        self.f2 = {"run_id": run_id, "t0": time.time(), "before": before, "region": region,
                   "threshold": threshold, "stale": False}
        self._release(failure="f2")
        self._background(self._watch_f2, self.f2)
        return "F2: Flink TaskManager killed. Watch Flink go red, then lag and freshness."

    def _watch_f2(self, f2):
        stale = lag = False
        while time.time() - f2["t0"] < 180 and self.f2 is f2 and self.failure == "f2":
            if not stale and (freshness() or 0) > STALE_S:
                stale = f2["stale"] = True
                self.note(f"F2 · detected after {time.time() - f2['t0']:.1f} s: the live view is "
                          f"stale (over {STALE_S} s)", ("f2",))
            if not lag and (prom(drill.LAG_PANEL) or 0) > f2["threshold"]:
                lag = True
                self.note(f"F2 · detected after {time.time() - f2['t0']:.1f} s: Flink's consumer lag "
                          f"passed {f2['threshold']:.0f} (two checkpoints of events)", ("f2",))
            if stale and lag:
                return
            time.sleep(1)

    def f2_recover(self):
        with self.lock:
            if self.busy:
                raise Refused(f"Wait: {self.busy} is still running")
            down = not running(TASKMANAGER)
            if self.failure != "f2" and not down:
                raise Refused("Nothing to recover: Flink is running")
            # As the drill: recover once the failure has shown. Before that, the job still
            # reads RUNNING and the live view is still fresh, so "recovered" would mean nothing.
            if self.f2 and not self.f2["stale"] and (freshness() or 0) <= STALE_S:
                raise Refused(f"Wait: F2 is not detected yet (the live view goes stale after "
                              f"{STALE_S} s)")
            self.busy = "Recover F2"
        try:
            start_taskmanager()
        except Exception:
            self._release()
            raise
        self.note("F2 · operator step: docker compose start flink-taskmanager", ("f2",))
        f2 = self.f2 or {"run_id": current_run(), "t0": time.time(), "before": {}, "region": None}
        self._release(failure=None)
        self._background(self._recovered_f2, f2, time.time())
        return "F2 recovery: TaskManager started. Flink restores its checkpoint and catches up."

    def _recovered_f2(self, f2, t1):
        while time.time() - t1 < 300:
            if self.failure == "f2":                 # killed again meanwhile
                return
            if job_state() == "RUNNING" and (freshness() or 99) <= STALE_S:
                self.note(f"F2 · recovered: the live view is fresh {time.time() - t1:.1f} s after the "
                          f"restart ({time.time() - f2['t0']:.0f} s outage)", ("f2", "recovered"))
                if f2.get("region"):
                    annotate("", region_of=f2["region"])
                break
            time.sleep(1)
        else:
            self.note("F2 · the live view was not fresh within 300 s of the restart", ("f2", "error"))
            return
        if not f2["before"]:
            return
        time.sleep(CHECKPOINT_S + 5)              # one checkpoint, so the replayed tail is flushed
        missing, dups = self.storage_check(f2["run_id"], f2["before"])
        self.note(f"F2 · checked: {missing} events missing and {dups} stored twice across "
                  f"{len(f2['before'])} devices", ("f2", "checked"))

    @staticmethod
    def storage_check(run_id, before):
        """drill.f2's check: no seq missing and none stored twice, from just before the
        kill to now. Bounded by ts, so it reads minutes of rows, not the whole run.

        One difference: the window starts no lower than each device's first stored seq. A
        drill always starts a clean run, but a demo run can begin with seqs the connector
        never saw (reconciliation explains them, as O5_connection_gap), and those are not
        a loss caused by F2."""
        values = ",".join(f"('{d}', {int(s)})" for d, s in before.items() if "'" not in d)
        missing = scalar(f"""
            WITH k(device_id, s0) AS (VALUES {values}),
                 e AS (SELECT device_id, min(seq) AS s_first, max(seq) AS s1 FROM telemetry
                       WHERE run_id = %(run)s AND ts > now() - interval '10 minutes' GROUP BY 1)
            SELECT count(*) FROM k JOIN e USING (device_id),
                   generate_series(greatest(k.s0 - 100, e.s_first), e.s1) g(seq)
            WHERE NOT EXISTS (SELECT 1 FROM telemetry t WHERE t.run_id = %(run)s
                              AND t.device_id = k.device_id AND t.seq = g.seq)""", {"run": run_id})
        dups = scalar("SELECT count(*) - count(DISTINCT (device_id, seq)) FROM telemetry "
                      "WHERE run_id = %s AND ts > now() - interval '10 minutes'", (run_id,))
        return int(missing or 0), int(dups or 0)

    # -- runs and reset
    def new_run(self):
        self._claim("New run")
        self._background(self._new_run)
        return f"Starting a new {PROFILE} run…"

    def _new_run(self):
        try:
            http_json(f"{EMULATOR}/reset", {})
            out = pulsectl("run", "start", "--profile", PROFILE)
            if out.returncode != 0:
                self.note(f"New run failed (exit {out.returncode}): {out.stderr.strip()[-160:]}", ("error",))
                return
            run_id = out.stdout.strip().splitlines()[-1]
            self.note(f"New run {run_id} · {PROFILE}", ("run",))
        finally:
            self._release()

    def reset(self):
        """Always allowed: the way back to a clean stack in front of an audience."""
        done = []
        http_json(f"{EMULATOR}/reset", {})
        done.append("emulator failures cleared")
        if not running(TASKMANAGER):
            start_taskmanager()
            done.append("TaskManager started")
        if leaked_renames():
            drill.write_aliases((json.dumps(without_renames(json.loads(drill.ALIASES.read_bytes())))
                                 + "\n").encode())
            done.append("F1 renames taken out of the alias map")
        with self.lock:
            for f in (self.f1, self.f2):
                if f and f.get("region"):
                    annotate("", region_of=f["region"])
            self.failure, self.f1, self.f2 = None, None, None
        self.note("Reset · " + ", ".join(done), ("reset",))
        return "Reset: " + ", ".join(done) + "."


DEMO = Demo()
ACTIONS = {
    "/f1": DEMO.f1_inject,
    "/f1/recover": DEMO.f1_recover,
    "/f2": DEMO.f2_kill,
    "/f2/recover": DEMO.f2_recover,
    "/new-run": DEMO.new_run,
    "/reset": DEMO.reset,
}


# ------------------------------------------------------------------ HTTP
def origin_allowed(origin):
    """No Origin (curl on this host) or one of Grafana's."""
    return origin is None or origin.rstrip("/") in ALLOWED_ORIGINS


class Handler(http.server.BaseHTTPRequestHandler):
    server_version = "pulse-demo-control"

    def log_message(self, fmt, *args):
        log(f"{self.command} {self.path} -> {fmt % args}")

    def _cors(self):
        origin = self.headers.get("Origin")
        if origin and origin_allowed(origin):
            self.send_header("Access-Control-Allow-Origin", origin)
            self.send_header("Vary", "Origin")

    def _reply(self, code, payload):
        body = json.dumps(payload).encode()
        self.send_response(code)
        self._cors()
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_OPTIONS(self):                       # CORS preflight from Grafana's page
        if not origin_allowed(self.headers.get("Origin")) or self.path not in ACTIONS:
            self._reply(403, {"message": "origin or path not allowed"})
            return
        self.send_response(204)
        self._cors()
        self.send_header("Access-Control-Allow-Methods", "POST")
        self.send_header("Access-Control-Allow-Headers",
                         self.headers.get("Access-Control-Request-Headers", "content-type"))
        self.send_header("Access-Control-Max-Age", "600")
        self.end_headers()

    def do_GET(self):
        if self.path == "/healthz":
            self._reply(200, {"ok": True})
        elif self.path == "/status":
            self._reply(200, DEMO.status())
        else:
            self._reply(404, {"message": "GET /status or /healthz; the actions are POST"})

    def do_POST(self):
        action = ACTIONS.get(self.path)
        if action is None:
            self._reply(404, {"message": f"unknown action {self.path}; allowed: {', '.join(ACTIONS)}"})
            return
        if not origin_allowed(self.headers.get("Origin")):
            self._reply(403, {"message": "origin not allowed"})
            return
        if self.headers.get("X-Grafana-Action") != "1":
            self._reply(403, {"message": "send the X-Grafana-Action: 1 header (Grafana's actions do)"})
            return
        length = int(self.headers.get("Content-Length") or 0)
        if length:
            self.rfile.read(min(length, 4096))
        try:
            self._reply(200, {"ok": True, "message": action()})
        except Refused as e:
            # Grafana 11.6 shows only "An error has occurred" for a 409, so the reason goes
            # to the demo log, where the presenter can read it (no line on the charts).
            log(f"refused {self.path}: {e}")
            annotate(f"Not run · {e}", ("refused",), kind=LOG)
            self._reply(409, {"ok": False, "message": str(e)})
        except Exception as e:
            traceback.print_exc()
            self._reply(500, {"ok": False, "message": f"{type(e).__name__}: {e}"})


def main():
    DEMO.sync_with_stack()
    server = http.server.ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    log(f"demo control on :{PORT}, profile {PROFILE}, origins {sorted(ALLOWED_ORIGINS)}")
    server.serve_forever()


if __name__ == "__main__":
    main()
