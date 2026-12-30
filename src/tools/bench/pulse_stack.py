"""Talking to a running Pulse stack: shared by the bench (REL-06) and the drills (REL-04).

Uses only the stdlib, the emulator's HTTP API, Prometheus, the Flink REST API and
`docker compose` (psql runs inside the TimescaleDB container). Ports follow the same
variables as docker-compose.yml, and `docker compose` reads COMPOSE_FILE and
COMPOSE_PROJECT_NAME from the environment, so an override file or a second stack
works without flags.
"""
import json
import os
import pathlib
import subprocess
import sys
import time
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]

EMULATOR = f"http://localhost:{os.getenv('EMULATOR_CONTROL_PORT', '9001')}"
PROMETHEUS = f"http://localhost:{os.getenv('PROMETHEUS_PORT', '9090')}"
FLINK = f"http://localhost:{os.getenv('FLINK_UI_PORT', '8082')}"
FLINK_JOB = "prc-02-thin-slice"        # env.execute() name and Kafka group id
STALE_S = 5                             # the live view calls a device silent past 5 s
CHECKPOINT_S = 10                       # CHECKPOINT_MS in thin_slice.py
# The health view's lag panel, for the Flink group only (trust-health.json).
LAG_PANEL = ('sum(min_over_time((kafka_consumergroup_lag{consumergroup="%s"} >= 0)[30s:5s]))'
             % FLINK_JOB)
INGEST_RATE = "sum(rate(pulse_connector_lines_total[1m]))"   # the health view's Ingest rate


def http(url, body=None, timeout=10):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read())


def compose(*args, check=True, timeout=180):
    return subprocess.run(["docker", "compose", *args], cwd=ROOT, capture_output=True,
                          text=True, check=check, timeout=timeout)


def psql(sql):
    """Rows of the query as lists of strings ('' for NULL)."""
    out = compose("exec", "-T", "timescaledb", "psql", "-U", "pulse", "-d", "pulse",
                  "-tA", "-F", "|", "-c", sql)
    return [line.split("|") for line in out.stdout.splitlines() if line]


def scalar(sql):
    rows = psql(sql)
    return float(rows[0][0]) if rows and rows[0][0] != "" else None


def prom(expr):
    """The instant value of a single-series PromQL expression, or None."""
    r = http(f"{PROMETHEUS}/api/v1/query?" + urllib.parse.urlencode({"query": expr}))
    res = r["data"]["result"]
    return float(res[0]["value"][1]) if res else None


def prom_vector(expr):
    """Every series of a PromQL expression: [(labels, value)]."""
    r = http(f"{PROMETHEUS}/api/v1/query?" + urllib.parse.urlencode({"query": expr}))
    return [(s["metric"], float(s["value"][1])) for s in r["data"]["result"]]


def job_state():
    jobs = http(f"{FLINK}/jobs/overview")["jobs"]
    live = [j["state"] for j in jobs if j["name"] == FLINK_JOB
            and j["state"] not in ("CANCELED", "FINISHED", "FAILED")]
    return live[0] if live else None


def freshness():
    """The live view's Freshness stat (live-view.json): now - newest ts, in seconds."""
    return scalar("SELECT extract(epoch FROM now() - max(ts)) FROM device_state")


def log(msg):
    print(f"  {time.strftime('%H:%M:%S')}  {msg}", flush=True)


def wait_until(what, test, timeout_s, every_s=1.0):
    deadline = time.monotonic() + timeout_s
    while True:
        value = test()
        if value:
            return value
        if time.monotonic() > deadline:
            sys.exit(f"  gave up after {timeout_s:g} s waiting for {what}")
        time.sleep(every_s)


def db_now():
    """Now, as Postgres sees it. dlq_at and stored_at are Postgres times, and the laptop's
    clock can differ from the Docker VM's, so a timing against them starts here."""
    return scalar("SELECT extract(epoch FROM clock_timestamp())")


def lag_threshold(rate):
    """The lag panel has 'risen' past two checkpoints' worth of events, plus 100.

    Flink commits its offsets only on a checkpoint, so a healthy job's lag climbs to
    about one checkpoint's worth before each commit. The bound comes from the ingest
    rate, not from the lag before the failure, which can still hold the previous
    run's catch-up (the panel keeps a 30 s floor).
    """
    return 2 * (rate or 0) * CHECKPOINT_S + 100


def start_run(profile, warmup_s):
    """Reset, start a fresh run, and wait until the live view is fresh for it."""
    for p in ("emulator", "flink-taskmanager"):
        if not compose("ps", "-q", "--status", "running", p).stdout.strip():
            sys.exit(f"  {p} is not running: make up first")
    if job_state() != "RUNNING":
        sys.exit(f"  Flink job {FLINK_JOB} is not RUNNING: make up first")
    http(f"{EMULATOR}/reset", {})
    out = compose("run", "--rm", "-T", "pulsectl", "run", "start", "--profile", profile)
    run_id = out.stdout.strip().splitlines()[-1]
    log(f"run {run_id} ({profile}), warming up {warmup_s:g} s")
    wait_until("the run's first stored row",
               lambda: scalar(f"SELECT count(*) FROM telemetry WHERE run_id = '{run_id}'"), 60)
    time.sleep(warmup_s)
    wait_until("a fresh live view", lambda: (freshness() or 99) <= STALE_S, 60)
    # the previous run's recovery must not still be in the lag panel
    wait_until("the Flink group's lag to settle",
               lambda: (prom(LAG_PANEL) or 0) <= lag_threshold(prom(INGEST_RATE)), 300, every_s=5)
    return run_id
