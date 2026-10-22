"""Benchmark tools: feed input topics and measure engine output.

  bench.py replay   <topic>                  recorded emulator data, real-time pace, ts shifted to now
  bench.py bulk     <topic> <devices> <secs> synthetic events as fast as possible (throughput test)
  bench.py latency  <out_topic> <label>      result delay = time result written - window end
  bench.py tput     <out_topic> <label> <devices>
  bench.py compare  <label_a> <label_b>      do both engines produce identical windows?
"""
import json, random, statistics, sys, time
from datetime import datetime, timezone
from confluent_kafka import Consumer, Producer

BOOT = "kafka:9092"
FLUSH = "flush"                       # device id for watermark-flush events, ignored in results

def producer():
    return Producer({"bootstrap.servers": BOOT, "linger.ms": 5, "queue.buffering.max.messages": 2_000_000})

def send(p, ev, kts=None):
    """kts: Kafka record timestamp (ms) = when the event 'reached Kafka'; default = now."""
    while True:
        try:
            p.produce(TOPIC, json.dumps(ev).encode(), key=ev["device_id"].encode(), **({"timestamp": kts} if kts else {}))
            return
        except BufferError:
            p.poll(0.05)

def ts_ms(iso):
    return int(datetime.strptime(iso, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc).timestamp() * 1000)

def flush_events(p, base_ms, seconds):
    """Events with later timestamps on both partitions so the last real windows close."""
    for i in range(seconds):
        for k in range(8):            # several keys -> both partitions get one
            send(p, {"device_id": f"{FLUSH}-{k}", "seq": i, "heart_rate_bpm": 0.0, "ts_ms": base_ms + i * 1000})

LOOPS = 2                             # 1-min windows close once a minute; 2 passes = ~10 min, 9 closings

def replay():
    rows = [json.loads(l) for l in open("/data/emulator_soak200.jsonl")]
    lag0 = statistics.median(ts_ms(r["event"]["ts"]) - r["arrival_s"] * 1000 for r in rows)
    span = rows[-1]["arrival_s"] + 0.1
    max_seq = {}
    for r in rows:
        max_seq[r["event"]["device_id"]] = max(max_seq.get(r["event"]["device_id"], 0), r["event"]["seq"])
    p, start = producer(), time.time()
    for loop in range(LOOPS):         # each pass continues time and seq where the previous one ended
        shift = (start + loop * span) * 1000 - lag0
        for r in rows:
            wait = start + loop * span + r["arrival_s"] - time.time()
            if wait > 0:
                p.poll(0); time.sleep(wait)
            e = r["event"]
            send(p, {"device_id": e["device_id"], "seq": e["seq"] + loop * max_seq[e["device_id"]],
                     "heart_rate_bpm": e["heart_rate_bpm"], "steps_cumulative": e["steps_cumulative"],
                     "ts_ms": int(ts_ms(e["ts"]) + shift)})
    end_ms = int(time.time() * 1000)
    for i in range(75):               # keep the watermark moving for 75 s so the last minute closes
        flush_events(p, end_ms + i * 1000, 1); p.poll(0); time.sleep(1)
    p.flush()
    print(f"replayed {len(rows)} events x {LOOPS} passes in {time.time()-start:.0f}s")

def bulk(devices, secs):
    rnd, p = random.Random(7), producer()
    base = int(time.time() * 1000) - secs * 1000
    hr = {d: 80.0 for d in range(devices)}
    steps = {d: 0 for d in range(devices)}
    held, n, t0 = [], 0, time.time()
    for s in range(secs):
        for d in range(devices):
            hr[d] = min(175, max(45, hr[d] + rnd.uniform(-2, 2)))
            steps[d] += rnd.randint(0, 3)
            ev = {"device_id": f"syn-{d:04d}", "seq": s + 1, "heart_rate_bpm": round(hr[d], 1),
                  "steps_cumulative": steps[d], "ts_ms": base + s * 1000 + d}
            if rnd.random() < 0.01:   # ~1 % late: emitted 5-8 s later
                held.append((s + rnd.randint(5, 8), ev)); continue
            send(p, ev, kts=ev["ts_ms"] + 50); n += 1
        for item in [h for h in held if h[0] <= s]:
            send(p, item[1], kts=item[1]["ts_ms"] + (item[0] - (item[1]["seq"] - 1)) * 1000); n += 1; held.remove(item)
        p.poll(0)
    for _, ev in held:
        send(p, ev); n += 1
    flush_events(p, base + (secs + 75) * 1000, 3)
    p.flush()
    print(f"bulk loaded {n} events ({devices} devices x {secs}s) in {time.time()-t0:.0f}s")

def consume(topic, idle_s, max_s):
    c = Consumer({"bootstrap.servers": BOOT, "group.id": f"m-{topic}-{time.time()}", "auto.offset.reset": "earliest"})
    c.subscribe([topic])
    rows, last, t0 = [], time.time(), time.time()
    while time.time() - last < idle_s and time.time() - t0 < max_s:
        m = c.poll(1.0)
        if m is None or m.error():
            continue
        last = time.time()
        v = json.loads(m.value())
        if not v["device_id"].startswith(FLUSH):
            v["written_ms"] = m.timestamp()[1]
            rows.append(v)
    c.close()
    return rows

def wend_ms(s):
    return int(datetime.strptime(s, "%Y-%m-%d %H:%M:%S.%f").replace(tzinfo=timezone.utc).timestamp() * 1000)

def pct(v, q):
    v = sorted(v); return v[min(len(v) - 1, int(q * (len(v) - 1)))]

def latency(label):
    rows = consume(TOPIC, idle_s=100, max_s=1200)   # 1-min windows: output arrives once a minute
    json.dump(rows, open(f"/results/windows_{label}.json", "w"))
    first = min(wend_ms(r["window_end"]) for r in rows)
    steady = [r for r in rows if wend_ms(r["window_end"]) >= first + 60_000]   # first 60 s = warm-up
    d = [(r["written_ms"] - wend_ms(r["window_end"])) / 1000 for r in steady]
    res = {"label": label, "windows": len(rows), "windows_scored": len(steady),
           "delay_p50_s": round(pct(d, .5), 2), "delay_p95_s": round(pct(d, .95), 2),
           "delay_max_s": round(max(d), 2), "overhead_p95_s": round(pct(d, .95) - 10, 2)}
    json.dump(res, open(f"/results/latency_{label}.json", "w")); print(json.dumps(res))

def tput(label, devices):
    """Steady-state throughput from how fast event time advances in the output.
    Each event-second holds `devices` events, so events/s = devices * (event-seconds closed per wall-second).
    Uses the middle 80 % of the output (skips start-up and the final flush)."""
    rows = consume(TOPIC, idle_s=60, max_s=1500)
    pts = sorted((r["written_ms"] / 1000, wend_ms(r["window_end"]) / 1000) for r in rows)
    pts = pts[len(pts) // 10: len(pts) * 9 // 10]
    xs, ys = [p[0] for p in pts], [p[1] for p in pts]
    mx, my = statistics.mean(xs), statistics.mean(ys)
    slope = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / sum((x - mx) ** 2 for x in xs)
    res = {"label": label, "windows": len(rows), "wall_span_s": round(xs[-1] - xs[0], 1),
           "event_s_per_wall_s": round(slope, 1), "throughput_ev_s": round(slope * devices)}
    json.dump(res, open(f"/results/tput_{label}.json", "w")); print(json.dumps(res))

def compare(a, b):
    A = {(r["device_id"], r["window_end"]): r for r in json.load(open(f"/results/windows_{a}.json"))}
    B = {(r["device_id"], r["window_end"]): r for r in json.load(open(f"/results/windows_{b}.json"))}
    common = A.keys() & B.keys()
    ends = sorted({k[1] for k in common})
    inner = {k for k in common if ends[0] < k[1] < ends[-1]}   # skip partial first/last windows
    fields = ["received", "late", "missing", "avg_hr", "min_hr", "max_hr", "steps"]
    diff = {f: sum(1 for k in inner if abs((A[k][f] or 0) - (B[k][f] or 0)) > 1e-6) for f in fields}
    totals = {f: sum(A[k][f] or 0 for k in inner) for f in ("received", "late", "missing")}
    res = {"a": a, "b": b, "windows_a": len(A), "windows_b": len(B), "common_inner": len(inner),
           "only_in_a": len(A.keys() - B.keys()), "only_in_b": len(B.keys() - A.keys()),
           "mismatch_by_field": diff, "inner_totals_a": totals}
    json.dump(res, open(f"/results/compare_{a}_vs_{b}.json", "w")); print(json.dumps(res))

if __name__ == "__main__":
    mode = sys.argv[1]
    TOPIC = sys.argv[2] if len(sys.argv) > 2 else None
    if mode == "replay": replay()
    elif mode == "bulk": bulk(int(sys.argv[3]), int(sys.argv[4]))
    elif mode == "latency": latency(sys.argv[3])
    elif mode == "tput": tput(sys.argv[3], int(sys.argv[4]))
    elif mode == "compare": compare(sys.argv[2], sys.argv[3])
