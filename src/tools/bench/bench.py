#!/usr/bin/env python3
"""REL-06: the unified bench. One subcommand per kind of benchmarks row.

    make bench ARGS="machine"                         # this machine's block and id
    make bench ARGS="soak"                            # 30-min soak-200: delay by stage,
                                                      #   throughput, memory and CPU
    make bench ARGS="soak --fresh --name before-1"    # the same on a fresh stack (M7 runs)
    make bench ARGS="stages --run <run_id>"           # delay by stage of a past run
    make bench ARGS="mem"                             # memory now, against the 3.5 GB target
    make bench ARGS="soak --profile-tools"            # plus py-spy, pg_stat_statements and
                                                      #   Flink busy/backpressure (REL-07)

Every result goes to results/<start>_<kind>[_<name>].json with the machine block
(machine.py), the git sha and the compose files in use. A machine that is not in
machines.json stops the run (--allow-unknown-machine for a check you will not cite).

Delay by stage is computed in SQL over `telemetry`, with the formulas of the metrics
contract (docs/contracts/metrics.md#delay-by-stage): exact per event, and it can be
recomputed later from the stored run. Replayed rows (origin = dlq_replay) and the
`sample` source are left out, as on the health view. The window is by event time
(`ts`), from the end of the warm-up to the end of the soak, read on the database's
clock, which the emulator shares (both run in the Docker VM).

With pg_stat_statements loaded (docker-compose.profiling.yml), every soak resets it
when the window opens and records the top statements when it closes. --profile-tools
also samples every Python process of the pipeline with py-spy for --pyspy-s in the
middle of the window, and records each Flink task's busy, backpressured and idle
time averaged over the window (L-profiling). py-spy adds load, so the runs that
measure a before/after pair leave it off.

Needs Python 3.9+, the stdlib and Docker, like the drills.
"""
import argparse
import datetime
import json
import os
import pathlib
import re
import statistics
import subprocess
import sys
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import machine                                                     # noqa: E402
from pulse_stack import (ROOT, compose, db_now, job_state, log, prom_vector,  # noqa: E402
                         psql, start_run, wait_until)

RESULTS = pathlib.Path(__file__).resolve().parent / "results"
MEM_TARGET_MIB = 3.5 * 1024        # deployment.md#resources: under 3.5 GB, as `make mem` shows it
SETTLE_S = 15                      # after the window, so its last events are stored
# docs/contracts/metrics.md#delay-by-stage. Order matters: it is the output order.
STAGES = (
    ("ingest", "ingested_at - ts"),
    ("validate", "validated_at - ingested_at"),
    ("store", "stored_at - validated_at"),
    ("end_to_end", "stored_at - ts"),       # M3 adds the live view's refresh (<= 1 s)
)
QUANTILES = (0.5, 0.95, 0.99)
PYSPY_IMAGE = "pulse-py-spy:dev"
PYSPY_TARGETS = ("connector", "validator", "ingest-sink", "flink-taskmanager")   # every Python process
FLINK_TASK_METRICS = ("busyTimeMsPerSecond", "backPressuredTimeMsPerSecond", "idleTimeMsPerSecond")
PGSS_TOP = """SELECT calls, round(total_exec_time::numeric, 1), round(mean_exec_time::numeric, 3), rows,
       left(regexp_replace(query, '\\s+', ' ', 'g'), 200)
FROM pg_stat_statements WHERE dbid = (SELECT oid FROM pg_database WHERE datname = 'pulse')
ORDER BY total_exec_time DESC LIMIT 12"""
# Database work over the window, whatever the statements: commits, rows written and WAL.
# The sinks' flush interval sets how many commits carry the same rows (REL-07).
DB_COUNTERS = ("xact_commit", "xact_rollback", "tup_inserted", "tup_updated",
               "wal_records", "wal_fpi", "wal_bytes", "wal_write", "wal_sync")
DB_COUNTERS_SQL = ("SELECT d.xact_commit, d.xact_rollback, d.tup_inserted, d.tup_updated, "
                   "w.wal_records, w.wal_fpi, w.wal_bytes, w.wal_write, w.wal_sync "
                   "FROM pg_stat_database d, pg_stat_wal w WHERE d.datname = 'pulse'")
# The Flink job's settings that a soak can be run with (thin_slice.py), as Compose
# passed them to the container that submitted it. A setting not listed ran at its default.
JOB_SETTINGS = ("FLUSH_MS", "BATCH_ROWS", "CHECKPOINT_MS", "PY_BUNDLE_MS")
JOB_CONTAINER = "pulse-flink-job"
FRAME_LINE = re.compile(r":\d+\)$")
RUN_ID = re.compile(r"^[A-Za-z0-9._:-]+$")
SIZE = re.compile(r"^\s*([0-9.]+)\s*([KMGT]?i?B)\s*$")
UNITS = {"B": 1, "kB": 1e3, "KB": 1e3, "MB": 1e6, "GB": 1e9, "TB": 1e12,
         "KiB": 2**10, "MiB": 2**20, "GiB": 2**30, "TiB": 2**40}


# --------------------------------------------------------------- pure parts
def parse_size(text):
    """Bytes in a docker stats size ('512MiB', '1.2GiB', '0B')."""
    m = SIZE.match(text.replace("kB", "KB"))
    if not m or m.group(2) not in UNITS:
        raise ValueError(f"not a size: {text!r}")
    return float(m.group(1)) * UNITS[m.group(2)]


def parse_stats_line(line):
    """One `docker stats --format '{{json .}}'` line -> (name, used MiB, limit MiB, CPU %)."""
    d = json.loads(line)
    used, limit = (parse_size(x) for x in d["MemUsage"].split("/"))
    return d["Name"], used / 2**20, limit / 2**20, float(d["CPUPerc"].rstrip("%") or 0)


def stages_sql(run_id, t0=None, t1=None):
    """One row: rows, devices, first and last ts, then per stage the quantiles and max."""
    if not RUN_ID.match(run_id):
        raise ValueError(f"not a run id: {run_id!r}")
    where = [f"run_id = '{run_id}'", "origin <> 'dlq_replay'", "source_id <> 'sample'"]
    if t0 is not None:
        where.append(f"ts >= to_timestamp({float(t0)})")
    if t1 is not None:
        where.append(f"ts < to_timestamp({float(t1)})")
    cols = ["count(*)", "count(DISTINCT device_id)",
            "extract(epoch FROM min(ts))", "extract(epoch FROM max(ts))"]
    q = ",".join(str(x) for x in QUANTILES)
    for _name, expr in STAGES:
        e = f"extract(epoch FROM {expr})"
        cols += [f"percentile_cont(ARRAY[{q}]) WITHIN GROUP (ORDER BY {e})", f"max({e})"]
    return f"SELECT {', '.join(cols)} FROM telemetry WHERE {' AND '.join(where)}"


def parse_stages(row, window_s=None):
    """The stages_sql row -> a result dict. Delays in seconds, rounded to the ms."""
    rows, devices = int(row[0]), int(row[1])
    out = {"rows": rows, "devices": devices}
    if rows == 0:
        return out
    first, last = float(row[2]), float(row[3])
    span = window_s if window_s else max(last - first, 1e-9)
    out["events_per_s"] = round(rows / span, 1)
    for i, (name, _) in enumerate(STAGES):
        qs = [float(x) for x in row[4 + 2 * i].strip("{}").split(",")]
        stage = {f"p{round(q * 100)}": round(v, 3) for q, v in zip(QUANTILES, qs)}
        stage["max"] = round(float(row[5 + 2 * i]), 3)
        out[name] = stage
    return out


def summarize_samples(samples):
    """docker stats samples [(t, {name: (used, limit, cpu)})] -> per-container and total."""
    per, totals = {}, []
    for _t, snap in samples:
        totals.append(sum(u for u, _l, _c in snap.values()))
        for name, (used, limit, cpu) in snap.items():
            p = per.setdefault(name, {"mem_max_mib": 0.0, "limit_mib": limit, "cpu": []})
            p["mem_max_mib"] = max(p["mem_max_mib"], used)
            p["cpu"].append(cpu)
    containers = {name: {"mem_max_mib": round(p["mem_max_mib"], 1), "limit_mib": round(p["limit_mib"]),
                         "cpu_mean_pct": round(statistics.mean(p["cpu"]), 1),
                         "cpu_max_pct": round(max(p["cpu"]), 1)}
                  for name, p in sorted(per.items())}
    return {"samples": len(samples), "containers": containers,
            "total_mem_max_mib": round(max(totals), 1) if totals else None,
            "total_mem_mean_mib": round(statistics.mean(totals), 1) if totals else None,
            "target_mib": MEM_TARGET_MIB}


def pyspy_top(lines, n=12):
    """py-spy raw output (one 'frame;frame;...;frame count' per stack) -> the share of
    samples per function, as the innermost frame (self) and anywhere in the stack
    (inclusive). Line numbers are dropped, so a function counts once."""
    total, own, incl = 0, {}, {}
    for line in lines:
        stack, _, count = line.strip().rpartition(" ")
        if not stack or not count.isdigit():
            continue
        c = int(count)
        total += c
        frames = [FRAME_LINE.sub(")", f) for f in stack.split(";")]
        own[frames[-1]] = own.get(frames[-1], 0) + c
        for f in set(frames):
            incl[f] = incl.get(f, 0) + c

    def top(d):
        return [[f, round(100 * c / total, 1)] for f, c in sorted(d.items(), key=lambda x: -x[1])[:n]]
    return {"samples": total, "self_pct": top(own), "inclusive_pct": top(incl)} if total else {"samples": 0}


def parse_pgss(rows):
    """PGSS_TOP rows -> dicts. The query is last and may hold the '|' separator."""
    return [{"calls": int(r[0]), "total_ms": float(r[1]), "mean_ms": float(r[2]), "rows": int(r[3]),
             "query": "|".join(r[4:])} for r in rows]


def counter_rates(before, after, window_s):
    """Each counter's change over the window, and per second."""
    return {k: {"delta": after[k] - before[k], "per_s": round((after[k] - before[k]) / window_s, 2)}
            for k in DB_COUNTERS}


def parse_db_counters(rows):
    return dict(zip(DB_COUNTERS, (int(v) for v in rows[0])))


def parse_job_settings(env):
    """JOB_SETTINGS from a container's env list (["KEY=value", ...])."""
    pairs = dict(e.split("=", 1) for e in env if "=" in e)
    return {k: pairs[k] for k in JOB_SETTINGS if k in pairs}


# What `compare` puts side by side: (label, path into a soak result). CPU and memory
# are per container; "db" is the work over the window (DB_COUNTERS).
COMPARE = (
    ("store p50 s", ("stages", "store", "p50")),
    ("store p95 s", ("stages", "store", "p95")),
    ("store p99 s", ("stages", "store", "p99")),
    ("end to end p50 s", ("stages", "end_to_end", "p50")),
    ("end to end p95 s", ("stages", "end_to_end", "p95")),
    ("end to end p99 s", ("stages", "end_to_end", "p99")),
    ("stored ev/s", ("stages", "events_per_s")),
    ("TaskManager CPU %", ("mem", "containers", "pulse-flink-taskmanager", "cpu_mean_pct")),
    ("TimescaleDB CPU %", ("mem", "containers", "pulse-timescaledb", "cpu_mean_pct")),
    ("Kafka CPU %", ("mem", "containers", "pulse-kafka", "cpu_mean_pct")),
    ("stack memory MiB", ("mem", "total_mem_max_mib")),
    ("db commits/s", ("db", "xact_commit", "per_s")),
    ("db rows inserted/s", ("db", "tup_inserted", "per_s")),
    ("db WAL syncs/s", ("db", "wal_sync", "per_s")),
    ("db WAL bytes/s", ("db", "wal_bytes", "per_s")),
)


def dig(body, path):
    for k in path:
        if not isinstance(body, dict) or k not in body:
            return None
        body = body[k]
    return body


def compare(before, after):
    """[(label, before median, min, max, after median, min, max, change of the median %)]."""
    rows = []
    for label, path in COMPARE:
        b = [v for v in (dig(r, path) for r in before) if v is not None]
        a = [v for v in (dig(r, path) for r in after) if v is not None]
        if not b or not a:
            continue
        mb, ma = statistics.median(b), statistics.median(a)
        change = round((ma - mb) / mb * 100, 1) if mb else None
        rows.append((label, mb, min(b), max(b), ma, min(a), max(a), change))
    return rows


def compare_problems(before, after):
    """What makes the two sets not comparable: machine, commit, run length, or a job
    setting other than FLUSH_MS that differs."""
    runs = before + after
    out = []
    for what, path in (("machine", ("machine", "id")), ("commit", ("machine", "git", "sha")),
                       ("minutes", ("minutes",)), ("profile", ("profile",))):
        seen = {str(dig(r, path)) for r in runs}
        if len(seen) > 1:
            out.append(f"{what} differs: {', '.join(sorted(seen))}")
    if any(dig(r, ("machine", "git", "dirty")) for r in runs):
        out.append("a run was taken on a dirty tree")
    others = {json.dumps({k: v for k, v in (dig(r, ("stack", "flink_job")) or {}).items()
                          if k != "FLUSH_MS"}, sort_keys=True) for r in runs}
    if len(others) > 1:
        out.append(f"job settings other than FLUSH_MS differ: {', '.join(sorted(others))}")
    return out


def flink_task_name(name):
    """Prometheus spells the chain with '_' for every punctuation mark; keep it short."""
    return re.sub(r"_+", " ", name).strip()


# --------------------------------------------------------- reading the stack
def running_containers():
    """Names of this compose project's running containers."""
    out = compose("ps", "--status", "running", "--format", "{{.Name}}").stdout
    return sorted(n for n in out.split() if n)


def docker_stats(names):
    out = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{json .}}", *names],
                         capture_output=True, text=True, timeout=60, check=True).stdout
    snap = {}
    for line in out.splitlines():
        if line.strip():
            name, used, limit, cpu = parse_stats_line(line)
            snap[name] = (used, limit, cpu)
    return snap


def cgroup_peaks(names):
    """Each container's memory.peak (since it started) and its limit hits. Images with
    no `cat` are skipped."""
    out = {}
    for n in names:
        r = subprocess.run(["docker", "exec", n, "cat", "/sys/fs/cgroup/memory.peak",
                            "/sys/fs/cgroup/memory.events"], capture_output=True, text=True, timeout=30)
        if r.returncode != 0:
            continue
        lines = r.stdout.split("\n")
        ev = dict(line.split() for line in lines[1:] if len(line.split()) == 2)
        out[n] = {"peak_mib": round(int(lines[0]) / 2**20, 1), "limit_hits": int(ev.get("max", 0)),
                  "oom_kills": int(ev.get("oom_kill", 0))}
    return out


def pgss_loaded(info):
    return "pg_stat_statements" in (info.get("shared_preload_libraries") or "")


def pgss_reset():
    psql("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
    psql("SELECT pg_stat_statements_reset()")


def flink_tasks(window_s):
    out = {}
    for m in FLINK_TASK_METRICS:
        for labels, v in prom_vector(f"avg_over_time(flink_taskmanager_job_task_{m}[{int(window_s)}s])"):
            task = f"{flink_task_name(labels.get('task_name', '?'))} #{labels.get('subtask_index', '0')}"
            out.setdefault(task, {})[m] = round(v, 1)
    return out


def pyspy_start(seconds, rate, outdir):
    """One py-spy container per target, in the target's PID namespace, all at once."""
    subprocess.run(["docker", "build", "-q", "-t", PYSPY_IMAGE, str(ROOT / "infra" / "py-spy")],
                   capture_output=True, text=True, check=True, timeout=600)
    outdir.mkdir(parents=True, exist_ok=True)
    procs = []
    for svc in PYSPY_TARGETS:
        cid = compose("ps", "-q", svc).stdout.strip()
        if not cid:
            continue
        procs.append((svc, subprocess.Popen(
            ["docker", "run", "--rm", "--pid", f"container:{cid}", "--cap-add", "SYS_PTRACE",
             "-v", f"{outdir}:/out", PYSPY_IMAGE, svc, str(int(seconds)), str(int(rate))],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)))
    return procs


def pyspy_finish(procs, outdir):
    out = {}
    for svc, p in procs:
        text, _ = p.communicate(timeout=600)
        cmdlines = {line.split(" pid ")[1].split(":")[0]: line.split(": ", 1)[1]
                    for line in text.splitlines() if " pid " in line and ": " in line}
        for f in sorted(outdir.glob(f"{svc}-*.txt")):
            pid = f.stem.rsplit("-", 1)[1]
            out[f.stem] = {"cmdline": cmdlines.get(pid), "exit": p.returncode,
                           **pyspy_top(f.read_text().splitlines())}
    return out


def job_settings():
    r = subprocess.run(["docker", "inspect", "-f", "{{json .Config.Env}}", JOB_CONTAINER],
                       capture_output=True, text=True, timeout=30)
    return parse_job_settings(json.loads(r.stdout)) if r.returncode == 0 else None


def stack_info():
    preload = psql("SHOW shared_preload_libraries")
    return {"compose_project": os.getenv("COMPOSE_PROJECT_NAME") or "pulse",
            "compose_files": os.getenv("COMPOSE_FILE") or "docker-compose.yml",
            "shared_preload_libraries": preload[0][0] if preload else None,
            "flink_job": job_settings()}


def fresh_stack():
    """`make clean` then `make up`: every measured run starts from empty volumes, so the
    database size and the Kafka backlog are the same in every run. Only on a compose
    project of its own: the default one holds the team's working data."""
    project = os.getenv("COMPOSE_PROJECT_NAME")
    if not project or project == "pulse":
        sys.exit("  --fresh deletes every volume of the compose project. Run measured soaks in a\n"
                 "  project of their own: COMPOSE_PROJECT_NAME=pulse-bench make bench ARGS=\"soak --fresh\"\n"
                 "  (stop the default stack first: the two share container names and ports)")
    os.environ.setdefault("BUILDX_NO_DEFAULT_ATTESTATIONS", "1")    # as the Makefile does (#71)
    log("fresh stack: down -v (every volume of this compose project), then up --build")
    compose("--profile", "comparison", "down", "-v", timeout=600)
    compose("up", "-d", "--build", timeout=1800)
    wait_until("the Flink job to run", lambda: job_state() == "RUNNING", 600, every_s=5)


def save(kind, name, started, body):
    RESULTS.mkdir(exist_ok=True)
    suffix = f"_{name}" if name else ""
    path = RESULTS / f"{started:%Y-%m-%dT%H%M}_{kind}{suffix}.json"
    path.write_text(json.dumps(body, indent=2) + "\n")
    return path


# ------------------------------------------------------------- subcommands
def cmd_machine(a):
    f = machine.resolve(allow_unknown=True)
    print(json.dumps(f, indent=2))
    return 0 if f["id"] else 1


def cmd_stages(a):
    row = psql(stages_sql(a.run, a.since, a.until))[0]
    print(json.dumps(parse_stages(row), indent=2))
    return 0


def cmd_mem(a):
    mach = machine.resolve(allow_unknown=a.allow_unknown_machine)
    started = datetime.datetime.now(datetime.timezone.utc)
    names = running_containers()
    if not names:
        sys.exit("  nothing is running: make up first")
    mem = summarize_samples([(time.time(), docker_stats(names))])
    mem["cgroup"] = cgroup_peaks(names)
    body = {"kind": "mem", "started": started.isoformat(timespec="seconds"), "machine": mach,
            "stack": stack_info(), "mem": mem}
    print_mem(mem)
    if a.save:
        print(f"  results              {save('mem', a.name, started, body).relative_to(ROOT)}")
    return 0


def cmd_soak(a):
    mach = machine.resolve(allow_unknown=a.allow_unknown_machine)
    started = datetime.datetime.now(datetime.timezone.utc)
    print(f"soak {a.profile}, {a.minutes:g} min, on {mach['id'] or 'an unknown machine'}")
    if a.fresh:
        fresh_stack()
    info = stack_info()
    if a.profile_tools and not pgss_loaded(info):
        sys.exit("  --profile-tools needs pg_stat_statements: start the stack with\n"
                 "  COMPOSE_FILE=docker-compose.yml:docker-compose.profiling.yml")
    run_id = start_run(a.profile, a.warmup_s)
    names = running_containers()
    if pgss_loaded(info):
        pgss_reset()
    pyspy_dir = RESULTS / f"{started:%Y-%m-%dT%H%M}_soak{'_' + a.name if a.name else ''}_py-spy"
    pyspy_at = max(0.0, a.minutes * 30 - a.pyspy_s / 2)      # centred in the window
    pyspy = None
    t0 = db_now()
    counters0 = parse_db_counters(psql(DB_COUNTERS_SQL))
    log(f"window opens: {a.minutes:g} min, a docker stats sample every {a.sample_s:g} s")
    samples, end = [], time.monotonic() + a.minutes * 60
    opened = time.monotonic()
    while time.monotonic() < end:
        tick = time.monotonic()
        if a.profile_tools and pyspy is None and tick - opened >= pyspy_at:
            log(f"py-spy: {a.pyspy_s:g} s on {', '.join(PYSPY_TARGETS)} at {a.pyspy_rate} Hz")
            pyspy = pyspy_start(a.pyspy_s, a.pyspy_rate, pyspy_dir)
        samples.append((time.time(), docker_stats(names)))
        if len(samples) % max(1, int(300 / a.sample_s)) == 0:
            log(f"{len(samples)} samples, {(end - time.monotonic()) / 60:.1f} min to go")
        time.sleep(max(0.0, a.sample_s - (time.monotonic() - tick)))
    t1 = db_now()
    counters1 = parse_db_counters(psql(DB_COUNTERS_SQL))
    log(f"window closed; waiting {SETTLE_S} s for its last events to be stored")
    time.sleep(SETTLE_S)

    statements = parse_pgss(psql(PGSS_TOP)) if pgss_loaded(info) else None   # before the bench's own query
    stages = parse_stages(psql(stages_sql(run_id, t0, t1))[0], window_s=t1 - t0)
    mem = summarize_samples(samples)
    mem["cgroup"] = cgroup_peaks(names)
    body = {"kind": "soak", "name": a.name, "profile": a.profile, "minutes": a.minutes,
            "warmup_s": a.warmup_s, "fresh": a.fresh, "started": started.isoformat(timespec="seconds"),
            "machine": mach, "stack": info, "run_id": run_id,
            "window": {"from": round(t0, 3), "to": round(t1, 3), "s": round(t1 - t0, 1)},
            "stages": stages, "mem": mem, "db": counter_rates(counters0, counters1, t1 - t0)}
    if statements is not None:
        body["pg_stat_statements"] = statements
    if a.profile_tools:
        body["flink_tasks"] = flink_tasks(t1 - t0)
        body["py_spy"] = pyspy_finish(pyspy, pyspy_dir) if pyspy else {}
        body["py_spy_s"], body["py_spy_rate_hz"] = a.pyspy_s, a.pyspy_rate
    path = save("soak", a.name, started, body)
    print_soak(body)
    print(f"  results              {path.relative_to(ROOT)}")
    return 0 if stages["rows"] else 1


def print_mem(mem):
    for name, c in mem["containers"].items():
        peak = mem.get("cgroup", {}).get(name)
        extra = f"  cgroup peak {peak['peak_mib']:>7.1f}, {peak['limit_hits']} limit hits" if peak else ""
        print(f"  {name:<26} {c['mem_max_mib']:>7.1f} / {c['limit_mib']:>5} MiB  "
              f"CPU mean {c['cpu_mean_pct']:>5.1f} %{extra}")
    print(f"  total                      {mem['total_mem_max_mib']:>7.1f} MiB "
          f"(target under {mem['target_mib']:.0f} MiB)")


def print_soak(body):
    s = body["stages"]
    print(f"\nsoak {body['profile']} on {body['machine']['id']}: run {body['run_id']}, "
          f"{s['rows']:,} rows from {s['devices']} devices over {body['window']['s']:.0f} s, "
          f"{s.get('events_per_s', 0)} ev/s")
    for name, _ in STAGES:
        if name in s:
            v = s[name]
            print(f"  {name:<11} p50 {v['p50']:>7.3f}  p95 {v['p95']:>7.3f}  p99 {v['p99']:>7.3f}  "
                  f"max {v['max']:>7.3f} s")
    print_mem(body["mem"])
    job = body.get("stack", {}).get("flink_job")
    if job is not None:
        print(f"  flink job            {', '.join(f'{k}={v}' for k, v in job.items()) or 'defaults'}")
    db = body.get("db")
    if db:
        print(f"  db per s             {db['xact_commit']['per_s']:,.1f} commits, "
              f"{db['tup_inserted']['per_s']:,.1f} rows inserted, {db['wal_sync']['per_s']:,.1f} WAL syncs, "
              f"{db['wal_bytes']['per_s'] / 1024:,.1f} KiB WAL")
    for task, m in body.get("flink_tasks", {}).items():
        print(f"  flink {task[:60]:<60} busy {m.get('busyTimeMsPerSecond', 0):>5.0f}  "
              f"backpressured {m.get('backPressuredTimeMsPerSecond', 0):>5.0f} ms/s")
    for q in body.get("pg_stat_statements", [])[:5]:
        print(f"  sql {q['total_ms']:>10.1f} ms  {q['calls']:>7} calls  {q['query'][:70]}")
    for proc, p in body.get("py_spy", {}).items():
        top = ", ".join(f"{f.split(' (')[0]} {pct}%" for f, pct in p.get("self_pct", [])[:3])
        print(f"  py-spy {proc:<28} {p.get('samples', 0):>6} samples  self: {top}")


def cmd_compare(a):
    load = lambda paths: [json.loads(pathlib.Path(p).read_text()) for p in paths]
    before, after = load(a.before), load(a.after)
    for problem in compare_problems(before, after):
        print(f"  not comparable: {problem}")
    flush = lambda rs: sorted({str(dig(r, ("stack", "flink_job", "FLUSH_MS")) or "default") for r in rs})
    print(f"  {len(before)} before (FLUSH_MS {', '.join(flush(before))}), "
          f"{len(after)} after (FLUSH_MS {', '.join(flush(after))}): median (min to max)")
    for label, mb, lb, hb, ma, la, ha, change in compare(before, after):
        pct = f"{change:+.1f} %" if change is not None else ""
        print(f"  {label:<20} {mb:>11,.3f} ({lb:,.3f} to {hb:,.3f})   {ma:>11,.3f} ({la:,.3f} to {ha:,.3f})   {pct}")
    return 1 if compare_problems(before, after) else 0


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("machine", help="print this machine's block and id")

    s = sub.add_parser("soak", help="a timed soak: delay by stage, throughput, memory, CPU")
    s.add_argument("--profile", default="soak-200")
    s.add_argument("--minutes", type=float, default=30)
    s.add_argument("--warmup-s", type=float, default=60)
    s.add_argument("--sample-s", type=float, default=10, help="docker stats interval")
    s.add_argument("--name", default="", help="a label for the result file (baseline, before-1, ...)")
    s.add_argument("--fresh", action="store_true",
                   help="down -v and up --build first: DELETES this compose project's volumes")
    s.add_argument("--profile-tools", action="store_true",
                   help="py-spy and Flink task times too (needs docker-compose.profiling.yml)")
    s.add_argument("--pyspy-s", type=float, default=60, help="py-spy duration, centred in the window")
    s.add_argument("--pyspy-rate", type=int, default=100, help="py-spy samples per second")

    g = sub.add_parser("stages", help="delay by stage of a stored run")
    g.add_argument("--run", required=True)
    g.add_argument("--since", type=float, help="event-time window start, Unix seconds")
    g.add_argument("--until", type=float, help="event-time window end, Unix seconds")

    c = sub.add_parser("compare", help="a before set of soak results against an after set")
    c.add_argument("--before", nargs="+", required=True, help="result files")
    c.add_argument("--after", nargs="+", required=True, help="result files")

    m = sub.add_parser("mem", help="memory of the running stack now")
    m.add_argument("--save", action="store_true", help="write a result file")
    m.add_argument("--name", default="")

    for p in (s, m):
        p.add_argument("--allow-unknown-machine", action="store_true",
                       help="run on a machine that is not in machines.json (not for cited rows)")
    a = ap.parse_args(argv)
    return {"machine": cmd_machine, "soak": cmd_soak, "stages": cmd_stages, "mem": cmd_mem,
            "compare": cmd_compare}[a.cmd](a)


if __name__ == "__main__":
    sys.exit(main())
