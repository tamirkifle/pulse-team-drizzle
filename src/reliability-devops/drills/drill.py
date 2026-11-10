#!/usr/bin/env python3
"""REL-04: the F1 and F2 failure drills, timed (docs/test-plan.md#failure-scenarios).

    make f1                       # 3 timed runs of F1, bad-data burst
    make f2                       # 3 timed runs of F2, Flink TaskManager killed
    python3 drill.py f2 --runs 1 --profile normal-10

Each run starts clean: POST /reset (runbook rule 1), a new run with
`pulsectl run start`, and a warm-up until the live view is fresh. Then it injects
the failure, polls once a second for the signals the health view shows, carries out
the documented recovery step, and checks what reached storage.

  F1  50 corrupt events (mixed) plus a 15 s schema change.
      detect   inject -> the "DLQ by reason (this run)" panel's query has a row
      checked  every corrupt event in the control record has its DLQ row; rows are
               still stored during the burst, and the live view is fresh again once
               the rename reverts (inside the window every event is renamed, T13, so
               the live view has nothing new to show until then)
      recover  the operator steps of ADR-0009 (ING-06): add the rename to the
               validator's alias map, wait until the validator sees it, and
               `pulsectl dlq replay --run <run> --reason missing_field`. Timed from the
               burst's first dlq_at to the stored_at of the last replayed row (both
               written by Postgres). Scripted, so there is no operator delay in it; the
               drill's own waits (the burst over, the live view fresh) are.
      checked  every renamed (device, seq) is stored with origin = dlq_replay (O8 by
               its definition; reconciliation is not built yet), and no corrupt row
               was replayed. aliases.json is put back after every run.

  F2  `docker compose kill flink-taskmanager`. Docker treats a kill as a manual
      stop, so unless-stopped does not bring it back: the operator does.
      detect   kill -> the live view's Freshness passes 5 s, and kill -> the health
               view's consumer-lag panel for the Flink group passes two checkpoints'
               worth of events at the ingest rate
      recover  `docker compose start flink-taskmanager` once both have shown, timed
               to the live view being fresh again; Flink restores its checkpoint
      checked  no seq missing and none stored twice for any device, from just
               before the kill to the end of the run

Results go to results/<date>_<scenario>.json, one entry per run, and a summary is
printed. Uses only the stdlib, the emulator's HTTP API, Prometheus, the Flink REST
API and `docker compose` (psql runs inside the TimescaleDB container).
"""
import argparse
import datetime
import json
import os
import pathlib
import platform
import statistics
import subprocess
import sys
import time
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
RESULTS = pathlib.Path(__file__).resolve().parent / "results"

EMULATOR = f"http://localhost:{os.getenv('EMULATOR_CONTROL_PORT', '9001')}"
PROMETHEUS = f"http://localhost:{os.getenv('PROMETHEUS_PORT', '9090')}"
FLINK = f"http://localhost:{os.getenv('FLINK_UI_PORT', '8082')}"
FLINK_JOB = "prc-02-thin-slice"        # env.execute() name and Kafka group id
ALIASES = ROOT / "src" / "ingestion" / "validator" / "aliases.json"
CONTAINER_ALIASES = "/app/validator-conf/aliases.json"   # the validator's mount (docker-compose.yml)
TARGET_S = 120                          # M4: detected on the health view within 2 min
STALE_S = 5                             # the live view calls a device silent past 5 s
CHECKPOINT_S = 10                       # CHECKPOINT_MS in thin_slice.py

F1_CORRUPT = {"count": 50, "mode": "mixed"}
F1_RENAME = {"window_s": 15}
F1_ALIASES = {"hr_bpm": "heart_rate_bpm", "spo2": "spo2_pct"}   # what schema-change renames
RECOVER_S = 180                         # replayed rows stored within this, or the run fails
# The health view's lag panel, for the Flink group only (trust-health.json).
LAG_PANEL = ('sum(min_over_time((kafka_consumergroup_lag{consumergroup="%s"} >= 0)[30s:5s]))'
             % FLINK_JOB)
INGEST_RATE = "sum(rate(pulse_connector_lines_total[1m]))"   # the health view's Ingest rate


# ------------------------------------------------------------------ plumbing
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


def job_state():
    jobs = http(f"{FLINK}/jobs/overview")["jobs"]
    live = [j["state"] for j in jobs if j["name"] == FLINK_JOB
            and j["state"] not in ("CANCELED", "FINISHED", "FAILED")]
    return live[0] if live else None


def freshness():
    """The live view's Freshness stat (live-view.json): now - newest ts, in seconds."""
    return scalar("SELECT extract(epoch FROM now() - max(ts)) FROM device_state")


def control_record():
    entries = http(f"{EMULATOR}/control-record?limit=5000")
    return entries.get("entries", entries) if isinstance(entries, dict) else entries


def num(anomaly_id):
    return int(anomaly_id.split("-")[1])


def entries_after(entries, head):
    """The control-record entries written after the inject whose id is `head`.

    The emulator starts its anomaly counter again when it restarts, but the control
    record file keeps the old lines, so ids repeat: an id above `head` can be hours
    old. The inject's own line is the last one with its id.
    """
    at = [i for i, e in enumerate(entries) if num(e["anomaly_id"]) == head]
    return entries[at[-1] + 1:] if at else []


def epoch(ts):
    """Unix time of a control-record ts (2026-11-04T23:36:04.022Z)."""
    return (datetime.datetime.strptime(ts, "%Y-%m-%dT%H:%M:%S.%fZ")
            .replace(tzinfo=datetime.timezone.utc).timestamp())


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


def write_aliases(data):
    """Replace aliases.json in one rename, as an editor saves it: the validator never
    reads a half-written file."""
    tmp = ALIASES.with_name(ALIASES.name + ".drill-tmp")
    tmp.write_bytes(data)
    os.replace(tmp, ALIASES)


def validator_sees(data):
    """The bind mount reaches the container after a delay (tens of ms idle, longer
    under load). A line replayed before that fails again."""
    out = compose("exec", "-T", "validator", "cat", CONTAINER_ALIASES, check=False)
    return out.returncode == 0 and out.stdout == data.decode()


def dlq_replay(run_id):
    """`pulsectl dlq replay` for the run's renamed rows. Exit 1 is a delivery failure
    that leaves its rows unmarked; the documented step is to run it again, once.
    Returns (exit code, rows sent over both attempts)."""
    sent = 0
    for attempt in (1, 2):
        out = compose("run", "--rm", "-T", "pulsectl", "dlq", "replay", "--run", run_id,
                      "--reason", "missing_field", check=False)
        for line in out.stdout.splitlines():
            if ": replayed " in line:
                sent += int(line.split(": replayed ")[1].split()[0])
        if out.returncode != 1:
            break
        log(f"dlq replay exit 1 (attempt {attempt}): {out.stdout.strip().splitlines()[-1:]}")
    return out.returncode, sent


# --------------------------------------------------------------- pure checks
def match_corrupt(corrupt, dlq_rows):
    """Pair each corrupt event of the control record with its DLQ row.

    corrupt: the control record's per-event details ({mode, device_id, seq_replaced}).
    dlq_rows: (device_id, seq or None, reason_code) since the inject.
    An out-of-range event keeps its seq, so it matches on (device, seq). A malformed
    line usually has no readable seq, so it takes an unused seq-less row of its device
    (the byte scan still finds the device id, emulator-behaviour.md). Returns the
    events with no DLQ row.
    """
    by_seq, seqless = set(), {}
    for device, seq, _reason in dlq_rows:
        if seq is None:
            seqless[device] = seqless.get(device, 0) + 1
        else:
            by_seq.add((device, seq))
    missing = []
    for e in corrupt:
        key = (e["device_id"], e["seq_replaced"])
        if key in by_seq:
            by_seq.discard(key)
        elif e["mode"] == "malformed" and seqless.get(e["device_id"], 0) > 0:
            seqless[e["device_id"]] -= 1
        else:
            missing.append(e)
    return missing


def lag_threshold(rate):
    """The lag panel has 'risen' past two checkpoints' worth of events, plus 100.

    Flink commits its offsets only on a checkpoint, so a healthy job's lag climbs to
    about one checkpoint's worth before each commit. The bound comes from the ingest
    rate, not from the lag before the failure, which can still hold the previous
    run's catch-up (the panel keeps a 30 s floor).
    """
    return 2 * (rate or 0) * CHECKPOINT_S + 100


def summarize(runs, keys):
    """min / median / max of each timing over the runs that recorded it."""
    out = {}
    for k in keys:
        vals = [r[k] for r in runs if isinstance(r.get(k), (int, float))]
        if vals:
            out[k] = {"min": round(min(vals), 1), "median": round(statistics.median(vals), 1),
                      "max": round(max(vals), 1), "n": len(vals)}
    return out


def with_renames(current, renames=F1_ALIASES):
    """The alias map with the F1 renames added and its version raised
    (valid-events.md#rules: raise `version` with every change)."""
    aliases = dict(current.get("aliases", {}))
    aliases.update(renames)
    return {"version": int(current.get("version", 0)) + 1, "aliases": aliases}


def renamed_keys(dlq_rows):
    """The (device, seq) of every renamed line: the rows replay is meant to recover."""
    return {(d, s) for d, s, reason in dlq_rows if reason == "missing_field" and s is not None}


# ---------------------------------------------------------------- one run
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


def f1(run_id):
    t0_db = db_now()                    # Postgres time: the filters below compare with dlq_at, stored_at
    t0 = time.time()
    head = num(http(f"{EMULATOR}/inject", {"scenario": "corrupt", "params": F1_CORRUPT})["anomaly_id"])
    http(f"{EMULATOR}/inject", {"scenario": "schema-change", "params": F1_RENAME})
    log(f"injected {F1_CORRUPT['count']} corrupt + a {F1_RENAME['window_s']} s schema change")

    since = f"run_id = '{run_id}' AND dlq_at >= to_timestamp({t0_db})"
    r = {"run_id": run_id, "injected_at": round(t0, 3)}
    worst_fresh, last_n, quiet_since = 0.0, -1, None
    while time.time() - t0 < 300:
        now = time.time()
        n = scalar(f"SELECT count(*) FROM dlq_events WHERE {since}") or 0
        if n and "detect_s" not in r:
            r["detect_s"] = round(now - t0, 1)
            log(f"detected: DLQ panel shows {n:g} rows after {r['detect_s']} s")
        fresh = freshness() or 0
        worst_fresh = max(worst_fresh, fresh)
        entries = entries_after(control_record(), head)
        corrupt = [e["details"] for e in entries if e.get("scenario") == "corrupt"
                   and "seq_replaced" in e.get("details", {})]
        reverted = [epoch(e["ts"]) for e in entries
                    if e.get("details", {}).get("event") == "schema_reverted"]
        if reverted and fresh <= STALE_S and "fresh_after_revert_s" not in r:
            r["fresh_after_revert_s"] = round(max(now - reverted[0], 0), 1)
        # done once the emulator has sent the whole burst, the DLQ is quiet for 5 s
        # and the live view is fresh again
        if n != last_n:
            last_n, quiet_since = n, now
        if (len(corrupt) >= F1_CORRUPT["count"] and "fresh_after_revert_s" in r
                and now - quiet_since >= 5):
            break
        time.sleep(1)
    else:
        log("the burst did not finish within 300 s")

    rows = psql(f"SELECT device_id, seq, reason_code, extract(epoch FROM dlq_at) "
                f"FROM dlq_events WHERE {since}")
    dlq = [(d, int(s) if s else None, reason) for d, s, reason, _ in rows]
    missing = match_corrupt(corrupt, dlq)
    first_dlq = min(float(row[3]) for row in rows) if rows else None
    last_dlq = max(float(row[3]) for row in rows) if rows else None
    r.update({
        "corrupt_injected": len(corrupt),
        "corrupt_in_dlq": len(corrupt) - len(missing),
        "renamed_in_dlq": sum(1 for _, _, reason in dlq if reason == "missing_field"),
        "dlq_rows": len(dlq),
        "dlq_by_reason": {k: sum(1 for _, _, x in dlq if x == k) for k in sorted({x for _, _, x in dlq})},
        "burst_s": round(last_dlq - first_dlq, 1) if rows else None,
        "worst_freshness_s": round(worst_fresh, 1),
        "stored_during_burst": int(scalar(
            f"SELECT count(*) FROM telemetry WHERE run_id = '{run_id}' AND stored_at >= to_timestamp({t0_db})") or 0),
        "disconnects": int(scalar(
            f"SELECT count(*) FROM ingest_ledger WHERE run_id = '{run_id}' AND event = 'stream_disconnected' "
            f"AND logged_at >= to_timestamp({t0_db})") or 0),
    })
    log(f"{r['corrupt_in_dlq']}/{r['corrupt_injected']} corrupt in the DLQ, {r['renamed_in_dlq']} renamed; "
        f"live view at most {r['worst_freshness_s']} s stale, fresh "
        f"{r.get('fresh_after_revert_s')} s after the rename reverted")

    r.update(recover_f1(run_id, t0_db, dlq, first_dlq))
    return r


def recover_f1(run_id, t0, dlq, first_dlq):
    """The ADR-0009 steps, timed. A step that does not finish fails the run, not the drill."""
    want = renamed_keys(dlq)
    r = {"renamed_rows": len(want), "recovery_s": None}
    original = ALIASES.read_bytes()
    try:
        return _recover_f1(run_id, t0, want, r, original, first_dlq)
    except (subprocess.TimeoutExpired, subprocess.CalledProcessError) as e:
        r["recovery_note"] = f"a recovery step failed: {' '.join(e.cmd[2:5])}: {type(e).__name__}"
        log(r["recovery_note"])
        return r
    finally:
        write_aliases(original)


def _recover_f1(run_id, t0, want, r, original, first_dlq):
    """Steps a-d: the renames into aliases.json, the validator sees them, replay, stored."""
    t1 = db_now()
    new = (json.dumps(with_renames(json.loads(original))) + "\n").encode()
    write_aliases(new)
    deadline = time.monotonic() + 30
    while not validator_sees(new):
        if time.monotonic() > deadline:
            r["recovery_note"] = "the validator did not see the alias map within 30 s"
            log(r["recovery_note"])
            return r
        time.sleep(0.2)
    r["replay_exit"], r["replay_sent"] = dlq_replay(run_id)
    log(f"recovery step: alias map v{json.loads(new)['version']}, "
        f"dlq replay sent {r['replay_sent']} (exit {r['replay_exit']})")

    replayed = f"run_id = '{run_id}' AND origin = 'dlq_replay'"
    got, deadline = set(), time.monotonic() + RECOVER_S
    while time.monotonic() < deadline:
        got = {(d, int(s)) for d, s in psql(f"SELECT device_id, seq FROM telemetry WHERE {replayed}")}
        if want <= got:
            break
        time.sleep(2)
    r["replayed_stored"] = len(want & got)
    r["corrupt_replayed"] = int(scalar(
        f"SELECT count(*) FROM dlq_events WHERE run_id = '{run_id}' AND dlq_at >= to_timestamp({t0}) "
        f"AND reason_code <> 'missing_field' AND replayed_at IS NOT NULL") or 0)
    if not want or not want <= got:
        r["recovery_note"] = (f"{len(want - got)} of {len(want)} renamed rows not stored "
                              f"within {RECOVER_S} s" if want else "no renamed rows to replay")
        log(r["recovery_note"])
        return r
    last_stored = scalar(f"SELECT extract(epoch FROM max(stored_at)) FROM telemetry WHERE {replayed}")
    r["replay_step_s"] = round(last_stored - t1, 1)
    r["recovery_s"] = round(last_stored - first_dlq, 1)     # test plan: first dlq_at -> last stored_at
    log(f"recovered: {len(want)} renamed rows stored as dlq_replay, {r['recovery_s']} s after the "
        f"first dlq_at ({r['replay_step_s']} s for the steps)")
    return r


def f2(run_id):
    baseline = prom(LAG_PANEL)
    threshold = lag_threshold(prom(INGEST_RATE))
    before = {d: int(s) for d, s in psql(
        f"SELECT device_id, max(seq) FROM telemetry WHERE run_id = '{run_id}' GROUP BY 1")}

    t0 = time.time()
    compose("kill", "flink-taskmanager")
    log(f"killed flink-taskmanager (lag panel at {baseline}, risen past {threshold:.0f})")
    r = {"run_id": run_id, "killed_at": round(t0, 3), "lag_before": baseline,
         "lag_threshold": round(threshold)}

    # Detection: poll until both signals show, then do the recovery step.
    while time.time() - t0 < TARGET_S + 60:
        now = time.time()
        if "stale_detect_s" not in r and (freshness() or 0) > STALE_S:
            r["stale_detect_s"] = round(now - t0, 1)
            log(f"detected: live view stale after {r['stale_detect_s']} s")
        if "lag_detect_s" not in r and (prom(LAG_PANEL) or 0) > threshold:
            r["lag_detect_s"] = round(now - t0, 1)
            log(f"detected: lag panel risen after {r['lag_detect_s']} s")
        if "flink_noticed_s" not in r and job_state() != "RUNNING":
            r["flink_noticed_s"] = round(now - t0, 1)
        if "stale_detect_s" in r and "lag_detect_s" in r:
            break
        time.sleep(1)
    found = [r[k] for k in ("stale_detect_s", "lag_detect_s") if k in r]
    r["detect_s"] = max(found) if len(found) == 2 else None     # the later of the two signals

    t1 = time.time()
    compose("start", "flink-taskmanager")
    log("recovery step: docker compose start flink-taskmanager")
    while time.time() - t1 < 300:
        now = time.time()
        state = job_state()
        if "flink_noticed_s" not in r and state != "RUNNING":
            r["flink_noticed_s"] = round(now - t0, 1)
        if state == "RUNNING" and (freshness() or 99) <= STALE_S:
            r["recovery_s"] = round(now - t1, 1)               # operator step -> live view fresh
            r["outage_s"] = round(now - t0, 1)                 # kill -> live view fresh
            log(f"recovered: live view fresh {r['recovery_s']} s after the restart "
                f"({r['outage_s']} s after the kill)")
            break
        time.sleep(1)
    else:
        r["recovery_s"] = None
        log("the live view was not fresh within 300 s of the restart")

    lag_back = None
    while time.time() - t1 < 300:
        if (prom(LAG_PANEL) or 0) <= threshold:
            lag_back = round(time.time() - t1, 1)
            break
        time.sleep(2)
    r["lag_recovered_s"] = lag_back

    # Let one checkpoint pass so the replayed tail is flushed, then check storage.
    time.sleep(15)
    values = ",".join(f"('{d}', {s})" for d, s in before.items()) or "(NULL, 0)"
    r["missing"] = int(scalar(f"""
        WITH k(device_id, s0) AS (VALUES {values}),
             e AS (SELECT device_id, max(seq) AS s1 FROM telemetry WHERE run_id = '{run_id}' GROUP BY 1)
        SELECT count(*) FROM k JOIN e USING (device_id), generate_series(greatest(k.s0 - 100, 1), e.s1) g(seq)
        WHERE NOT EXISTS (SELECT 1 FROM telemetry t WHERE t.run_id = '{run_id}'
                          AND t.device_id = k.device_id AND t.seq = g.seq)""") or 0)
    r["duplicates"] = int(scalar(
        f"SELECT count(*) - count(DISTINCT (device_id, seq)) FROM telemetry WHERE run_id = '{run_id}'") or 0)
    r["duplicate_quality_rows"] = int(scalar(
        f"SELECT count(*) FROM quality_events WHERE run_id = '{run_id}' AND kind = 'duplicate'") or 0)
    r["checked_devices"] = len(before)
    log(f"storage: {r['missing']} seqs missing, {r['duplicates']} stored twice "
        f"over {len(before)} devices")
    return r


# --------------------------------------------------------------------- main
def preflight_f1():
    """F1 recovery needs ING-06 in the running images: `make up` rebuilds them."""
    if compose("run", "--rm", "-T", "pulsectl", "dlq", "replay", "--help", check=False).returncode != 0:
        sys.exit("  pulsectl has no `dlq replay`: the stack predates ING-06, run make up")
    if not compose("ps", "-q", "--status", "running", "validator").stdout.strip():
        sys.exit("  the validator is not running: make up first")
    if compose("exec", "-T", "validator", "cat", CONTAINER_ALIASES, check=False).returncode != 0:
        sys.exit(f"  the validator has no {CONTAINER_ALIASES}: the stack predates ING-06, run make up")
    ALIASES.with_name(ALIASES.name + ".drill-tmp").unlink(missing_ok=True)   # left by a killed drill
    current = json.loads(ALIASES.read_bytes())    # a broken map would fail every run
    leaked = sorted(set(F1_ALIASES) & set(current.get("aliases", {})))
    if leaked:
        sys.exit(f"  {ALIASES.relative_to(ROOT)} already maps {leaked}: a drill was killed before it "
                 f"put the file back. Restore it (git checkout -- that file) and run again")


def passed(scenario, r):
    if not r.get("detect_s") or r["detect_s"] > TARGET_S:
        return False
    if scenario == "f1":
        return (r["corrupt_in_dlq"] == r["corrupt_injected"] > 0 and r["stored_during_burst"] > 0
                and r.get("fresh_after_revert_s") is not None
                and r.get("recovery_s") is not None and r.get("replay_exit") == 0
                and r.get("corrupt_replayed") == 0)
    return r.get("recovery_s") is not None and r["missing"] == 0 and r["duplicates"] == 0


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("scenario", choices=["f1", "f2"])
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--profile", default="soak-200")
    ap.add_argument("--warmup-s", type=float, default=30)
    a = ap.parse_args(argv)

    if a.scenario == "f1":
        preflight_f1()
    started = datetime.datetime.now(datetime.timezone.utc)
    print(f"{a.scenario.upper()} x {a.runs} on {a.profile}")
    keys = (["detect_s", "burst_s", "worst_freshness_s", "fresh_after_revert_s", "replay_step_s",
             "recovery_s"]
            if a.scenario == "f1" else
            ["stale_detect_s", "lag_detect_s", "detect_s", "flink_noticed_s", "recovery_s",
             "outage_s", "lag_recovered_s"])
    RESULTS.mkdir(exist_ok=True)
    path = RESULTS / f"{started:%Y-%m-%dT%H%M}_{a.scenario}.json"
    runs = []

    def save():
        """Written after every run, so a run that stops the drill keeps the ones before it."""
        out = {"scenario": a.scenario, "profile": a.profile, "started": started.isoformat(timespec="seconds"),
               "host": platform.node(), "target_detect_s": TARGET_S, "runs_requested": a.runs, "runs": runs,
               "summary": summarize(runs, keys),
               "all_pass": len(runs) == a.runs and all(r["pass"] for r in runs)}
        path.write_text(json.dumps(out, indent=2) + "\n")
        return out

    for i in range(1, a.runs + 1):
        print(f"run {i}/{a.runs}")
        run_id = start_run(a.profile, a.warmup_s)
        r = f1(run_id) if a.scenario == "f1" else f2(run_id)
        r["pass"] = passed(a.scenario, r)
        runs.append(r)
        save()
    out = save()

    print(f"\n{a.scenario.upper()} summary ({len(runs)} runs, {a.profile})")
    for k, v in out["summary"].items():
        print(f"  {k:<20} min {v['min']:>6}  median {v['median']:>6}  max {v['max']:>6}  (n={v['n']})")
    print(f"  pass                 {sum(r['pass'] for r in runs)}/{len(runs)}")
    for note in sorted({r["recovery_note"] for r in runs if r.get("recovery_note")}):
        print(f"  recovery             {note}")
    print(f"  results              {path.relative_to(ROOT)}")
    return 0 if out["all_pass"] else 1

if __name__ == "__main__":
    sys.exit(main())
