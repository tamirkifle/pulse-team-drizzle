#!/bin/bash
# 60-second trust demo for the Friday review.
#   ./demo.sh          uses ../pulse-emulator
#   ./demo.sh /path/to/pulse-emulator
set -e
EMU="${1:-$(cd "$(dirname "$0")/../pulse-emulator" && pwd)}"
HERE="$(cd "$(dirname "$0")" && pwd)"
RUN="$HERE/.run"; mkdir -p "$RUN"
C='\033[36m'; G='\033[32m'; B='\033[1m'; X='\033[0m'

cleanup(){ pkill -f "emulator.py" 2>/dev/null || true; }
trap cleanup EXIT
cleanup; sleep 1

echo -e "${C}${B}>>> starting emulator: 10 devices @ 1 Hz, seed 42${X}"
( cd "$EMU" && nohup python3 emulator.py --profile normal-10 --seed 42 \
    --control-record "$RUN/control-record.jsonl" > "$RUN/emulator.log" 2>&1 & )
sleep 2
curl -s -X POST localhost:9001/reset > /dev/null     # rule 1: every measured run starts clean
echo -e "${G}>>> /reset done — no anomalies carried over from a previous run${X}"
: > "$RUN/control-record.jsonl"

# failure timeline, injected in the background while the monitor watches
(
  sleep 4
  echo -e "\n${C}${B}### INJECT 1/3  dropout — pulse-dev-003 goes dark for 10s${X}" >&2
  curl -s -X POST localhost:9001/inject -H 'Content-Type: application/json' \
    -d '{"scenario":"dropout","params":{"device_id":"pulse-dev-003","window_s":10}}' >/dev/null
  sleep 16
  echo -e "\n${C}${B}### INJECT 2/3  schema-change — heart_rate_bpm becomes hr_bpm for 15s${X}" >&2
  curl -s -X POST localhost:9001/inject -H 'Content-Type: application/json' \
    -d '{"scenario":"schema-change"}' >/dev/null
  sleep 22
  echo -e "\n${C}${B}### INJECT 3/3  corrupt — 5 bad payloads${X}" >&2
  curl -s -X POST localhost:9001/inject -H 'Content-Type: application/json' \
    -d '{"scenario":"corrupt","params":{"count":5,"mode":"mixed"}}' >/dev/null
) &

python3 "$HERE/loss_monitor.py" --duration 58

echo
echo -e "${C}${B}>>> GROUND TRUTH (the emulator's own control record)${X}"
python3 - "$RUN/control-record.jsonl" <<'PY'
import json,sys,collections
rows=[json.loads(l) for l in open(sys.argv[1])]
drop=0; start=None
c=collections.Counter()
for r in rows:
    if r.get("kind")!="anomaly": continue
    d=r.get("details",{}); s=r.get("scenario")
    if s=="dropout" and "first_missing_seq" in d: start=d["first_missing_seq"]
    if s=="dropout" and "last_missing_seq" in d: drop+=d["last_missing_seq"]-start+1
    if s=="corrupt" and d.get("mode")=="malformed": c["malformed"]+=1
    if s=="corrupt" and d.get("mode")=="out_of_range": c["out_of_range"]+=1
    if s=="schema-change" and "window_s" in d: c["schema_windows"]+=1
print(f"   dropout swallowed : {drop} events")
print(f"   malformed lines   : {c['malformed']}")
print(f"   poison values     : {c['out_of_range']}")
print(f"   schema windows    : {c['schema_windows']}  (control record gives the WINDOW, never the event count)")
print(f"\n   -> compare these against the detector's numbers above.")
PY
