"""Record a soak-200 stream from the emulator into a file, so both engines get the identical input.

Only `late` is injected (5 s delay, 20 events every 30 s): the comparison slice reads valid-events,
so corrupt / schema-changed events would never reach it anyway. Lines are stored in arrival order,
with the arrival offset (seconds since the first line), so the replayer can reproduce the timing.

Output: data/emulator_soak200.jsonl  ->  {"arrival_s": 1.234, "event": {...}}
"""
import json, socket, time, urllib.request

DURATION_S = 300
LATE_EVERY_S = 30

def ctl(method, path, body=None):
    r = urllib.request.Request("http://localhost:9001" + path, method=method,
                               data=json.dumps(body).encode() if body is not None else None,
                               headers={"Content-Type": "application/json"})
    return json.loads(urllib.request.urlopen(r, timeout=5).read())

f = socket.create_connection(("localhost", 9000)).makefile()
ctl("POST", "/reset"); ctl("POST", "/profile", {"preset": "soak-200"})
time.sleep(3)
for _ in range(2000):            # drop the first few hundred lines (warm-up / previous profile)
    f.readline()

out, t0, next_late, n, late = open("data/emulator_soak200.jsonl", "w"), time.time(), LATE_EVERY_S, 0, 0
while time.time() - t0 < DURATION_S:
    if time.time() - t0 >= next_late:
        ctl("POST", "/inject", {"scenario": "late", "params": {"count": 20, "delay_s": 5}})
        late += 20; next_late += LATE_EVERY_S
    line = f.readline()
    try:
        ev = json.loads(line)
    except ValueError:
        continue
    out.write(json.dumps({"arrival_s": round(time.time() - t0, 4), "event": ev}) + "\n"); n += 1
out.close()
ctl("POST", "/reset"); ctl("POST", "/profile", {"preset": "normal-10"})
print(f"recorded {n} events in {DURATION_S}s ({n/DURATION_S:.0f} ev/s), {late} late injected")
