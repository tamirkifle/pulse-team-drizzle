"""Collect results/*.json and results/stats_*.csv into the tables of RESULTS.md (median of the runs).

Only the part between the `tables:start` / `tables:end` markers is regenerated; the text around it is kept."""
import csv, glob, json, os, statistics
from collections import defaultdict

R = "results"
def load(pattern):
    return [json.load(open(p)) for p in sorted(glob.glob(os.path.join(R, pattern)))]

def mem_mib(s):
    v = s.split("/")[0].strip()
    for unit, k in (("GiB", 1024), ("MiB", 1), ("KiB", 1 / 1024)):
        if v.endswith(unit):
            return float(v[:-len(unit)]) * k
    return 0.0

def stats(label_glob, names):
    cpu, mem = defaultdict(list), defaultdict(float)
    for p in glob.glob(os.path.join(R, f"stats_{label_glob}.csv")):
        for row in csv.DictReader(open(p)):
            if row["name"] in names and row["cpu"].endswith("%"):
                c = float(row["cpu"][:-1])
                if c > 0.5:                      # ignore idle samples before/after the run
                    cpu[row["name"]].append(c)
                mem[row["name"]] = max(mem[row["name"]], mem_mib(row["mem"]))
    return {n: (round(statistics.mean(cpu[n])) if cpu[n] else None, round(mem[n])) for n in names}

def med(rows, key):
    v = [r[key] for r in rows if r.get(key) is not None]
    if not v:
        return None
    m = round(statistics.median(v), 2)
    return int(m) if m == int(m) else m

lat = {e: [r for r in load("latency_*.json") if r["label"].startswith(e)] for e in ("flink", "spark")}
tp = {e: [r for r in load("tput_*.json") if r["label"].startswith(e)] for e in ("flink", "spark")}
cmp_ = load("compare_*.json")
s_lat = stats("latency-*", ["ftm", "fjm", "spk"])
s_tp = {**stats("tput-flink-*", ["ftm", "fjm"]), **stats("tput-spark-*", ["spk"])}

def runs(d, what):   # "3 latency runs", or "3 Flink / 2 Spark throughput runs" when the engines differ
    n = {e: len(d[e]) for e in ("flink", "spark")}
    return f"{n['flink']} {what} runs" if n["flink"] == n["spark"] else f"{n['flink']} Flink / {n['spark']} Spark {what} runs"

L = ["Method, inputs and conditions: see [README.md](README.md). Values are the **median of "
     f"{runs(lat, 'latency')} and {runs(tp, 'throughput')}**. "
     "Worker caps: 2 CPUs / 2 GB per engine. CPU % is of one core (200 % = both cores busy).", "",
     "## Latency (recorded emulator data at soak-200 pace, 1-min windows, 10 s lateness bound)", "",
     "| Engine | delay p50 | delay p95 | engine overhead p95 (delay − 10 s) | delay max | windows scored |",
     "|---|---|---|---|---|---|"]
for e in ("flink", "spark"):
    L.append(f"| {e.title()} | {med(lat[e],'delay_p50_s')} s | {med(lat[e],'delay_p95_s')} s | "
             f"{med(lat[e],'overhead_p95_s')} s | {med(lat[e],'delay_max_s')} s | {med(lat[e],'windows_scored')} |")
L += ["", "Per run (p95 s): " + "; ".join(
    f"{e} " + ", ".join(str(r['delay_p95_s']) for r in lat[e]) for e in ("flink", "spark")), "",
    "## Throughput (synthetic: 1,000 devices × 3,000 s = 3 M events, preloaded)", "",
    "| Engine | sustained throughput | per run |", "|---|---|---|"]
for e in ("flink", "spark"):
    L.append(f"| {e.title()} | {med(tp[e],'throughput_ev_s'):,.0f} ev/s | "
             + ", ".join(f"{r['throughput_ev_s']:,}" for r in tp[e]) + " |" if tp[e] else f"| {e.title()} | n/a | |")
L += ["", "## Resources (docker stats, busy samples)", "",
      "| Container | role | latency test: avg CPU / peak mem | throughput test: avg CPU / peak mem |", "|---|---|---|---|"]
for n, role in (("ftm", "Flink TaskManager (worker)"), ("fjm", "Flink JobManager"), ("spk", "Spark local[2] (driver + worker)")):
    a, b = s_lat.get(n, (None, 0)), s_tp.get(n, (None, 0))
    L.append(f"| {n} | {role} | {a[0]} % / {a[1]} MiB | {b[0]} % / {b[1]} MiB |")
L += ["", "## Correctness (latency runs: same input → same rows?)", "",
      "| Run | rows Flink / Spark | compared (inner) | only in one | mismatching values (all 7 fields) | received / late / missing in compared rows |",
      "|---|---|---|---|---|---|"]
for c in cmp_:
    t = c["inner_totals_a"]
    L.append(f"| {c['a'].split('-')[-1]} | {c['windows_a']} / {c['windows_b']} | {c['common_inner']} | "
             f"{c['only_in_a']} / {c['only_in_b']} | {sum(c['mismatch_by_field'].values())} | "
             f"{t['received']:,} / {t['late']} / {t['missing']} |")
START, END = "<!-- tables:start -->", "<!-- tables:end -->"
doc = open("RESULTS.md", encoding="utf-8").read()
doc = doc[:doc.index(START) + len(START)] + "\n" + "\n".join(L) + "\n" + doc[doc.index(END):]
open("RESULTS.md", "w", encoding="utf-8", newline="\n").write(doc)
print("\n".join(L))
